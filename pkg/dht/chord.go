package dht

import (
	"fmt"
	"net/rpc"
	"sync"
)

// NodoChord simula un nodo en un anillo Chord de 8 bits (0-255).
// NOTA: Esta es una version simplificada de Chord para fines educativos.
// Cada vecino (sucesor/predecesor/entrada de finger table) se guarda como
// Direccion (para RPC) y como ID lógico (para calculo de rangos), porque
// el ID no se puede derivar del puerto (varios nodos comparten puerto 5000
// en setups con Docker).
type NodoChord struct {
	ID             int
	Direccion      string
	Sucesor        string
	SucesorID      int
	Predecesor     string
	PredecesorID   int
	FingerTable    [3]string
	FingerTableIDs [3]int
	Datos          map[int]string
	mu             sync.RWMutex
}

// TODO 8: Implementar NuevoNodo.
// Inicializar el nodo con ID, Direccion, sucesor (e ID lógico del sucesor),
// predecesor (e ID lógico del predecesor) dados.
// Construir la FingerTable con 3 entradas.
func NuevoNodo(id int, Direccion, sucesor string, sucesorID int, predecesor string, predecesorID int) *NodoChord {
	n := &NodoChord{
		ID:           id,
		Direccion:    Direccion,
		Sucesor:      sucesor,
		SucesorID:    sucesorID,
		Predecesor:   predecesor,
		PredecesorID: predecesorID,
		Datos:        make(map[int]string),
	}

	// Inicializamos la Finger Table apuntando al sucesor por defecto
	for i := 0; i < 3; i++ {
		n.FingerTable[i] = sucesor
		n.FingerTableIDs[i] = sucesorID
	}

	return n
}

// ActualizarAnillo reconfigura el sucesor y predecesor del nodo.
// Lo invoca bucleEstabilizacionChord del main cada 10 segundos
// después de recorrer la membresía descubierta por Gossip.
// Sin esto, el anillo Chord quedaría estático en la configuración inicial
// (PEERS) y nunca integraría los nodos descubiertos dinámicamente via Gossip.
// NOTA sobre crash de un nodo: si un miembro deja de responder, Identificarse
// falla y ese nodo se excluye de la reconfiguración, auto-reparando el anillo en ~10s.
// La membresía de Gossip sigue listando al nodo caído (no hay detector de
// fallos en este PG3 simplificado), y los datos del rango del nodo caído
// se pierden (PG3 no replica).
func (n *NodoChord) ActualizarAnillo(sucesor string, sucesorID int, predecesor string, predecesorID int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Sucesor = sucesor
	n.SucesorID = sucesorID
	n.Predecesor = predecesor
	n.PredecesorID = predecesorID
	for i := 0; i < 3; i++ {
		n.FingerTable[i] = sucesor
		n.FingerTableIDs[i] = sucesorID
	}
}

// TODO 9: Implementar EsResponsable.
// Retorna true si la clave esta en el intervalo (n.PredecesorID, n.ID] mod 256.
// Equivale a succ(clave) = n.ID (convencion Chord estandar).
// Usar la función auxiliar entre.
func (n *NodoChord) EsResponsable(clave int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()

	// Si estamos completamente solos en el anillo, somos responsables de todo
	if n.Predecesor == n.Direccion {
		return true
	}

	return entre(clave, n.PredecesorID, n.ID)
}

// TODO 10: Implementar MejorSalto.
// Busca en la FingerTable el nodo mas cercano que preceda a la clave.
// Retorna la Direccion del mejor nodo (o el sucesor si no hay mejor).
func (n *NodoChord) MejorSalto(clave int) string {
	n.mu.RLock()
	defer n.mu.RUnlock()

	// Recorremos la tabla al revés buscando el salto más largo posible
	for i := len(n.FingerTableIDs) - 1; i >= 0; i-- {
		idCandidato := n.FingerTableIDs[i]
		dirCandidato := n.FingerTable[i]

		if dirCandidato != "" && dirCandidato != n.Direccion {
			// Evaluamos en rango abierto (n.ID, clave) si el candidato nos acerca sin pasarse
			if entre(idCandidato, n.ID, clave) && idCandidato != clave {
				return dirCandidato
			}
		}
	}

	return n.Sucesor
}

// TODO 11: Implementar Almacenar y Obtener.
// Almacenar guarda un par clave-valor localmente (protegido con mutex).
// Obtener recupera un valor por clave. Retorna el valor y un bool indicando si existe.
func (n *NodoChord) Almacenar(clave int, valor string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Datos[clave] = valor
}

func (n *NodoChord) Obtener(clave int) (string, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	valor, existe := n.Datos[clave]
	return valor, existe
}

// TODO 12: Implementar entre.
// Función auxiliar: retorna true si valor esta en (inicio, fin] (modulo 256).
func entre(valor, inicio, fin int) bool {
	// Normalizamos los valores al espacio de claves de 8 bits (0-255)
	valor = (valor%256 + 256) % 256
	inicio = (inicio%256 + 256) % 256
	fin = (fin%256 + 256) % 256

	if inicio < fin {
		// Caso típico: Sin salto por el cero (ej. entre 50 y 100)
		return valor > inicio && valor <= fin
	}
	if inicio > fin {
		// Caso circular: Cruza el extremo del anillo (ej. entre 240 y 10)
		return valor > inicio || valor <= fin
	}
	// Si inicio == fin, cubre todo el anillo excepto ese punto, o el anillo completo
	return valor != inicio
}

// --- Servicio RPC para forwarding en cadena (Chord puro) ---

// ArgsStore es la solicitud RPC para almacenar una clave-valor.
type ArgsStore struct {
	Clave int
	Valor string
}

// RespStore es la respuesta RPC de almacenamiento.
type RespStore struct {
	NodoID          int
	NodoResponsable string
}

// ArgsLookup es la solicitud RPC para buscar una clave.
type ArgsLookup struct {
	Clave int
}

// RespLookup es la respuesta RPC de búsqueda.
type RespLookup struct {
	Valor           string
	Encontrado      bool
	NodoID          int
	NodoResponsable string
}

// ServicioChord expone métodos RPC que hacen forwarding en cadena
// usando la finger table (MejorSalto) when el nodo no es responsable.
type ServicioChord struct {
	Nodo *NodoChord
}

// TODO 13: Implementar Almacenar (RPC).
// Si el nodo es responsable, guardar localmente; si no, forwardea via
// MejorSalto por RPC al siguiente nodo en la cadena.
func (s *ServicioChord) Almacenar(args ArgsStore, resp *RespStore) error {
	if s.Nodo.EsResponsable(args.Clave) {
		s.Nodo.Almacenar(args.Clave, args.Valor)
		resp.NodoID = s.Nodo.ID
		resp.NodoResponsable = s.Nodo.Direccion
		return nil
	}

	// No somos responsables: Forwarding al siguiente salto lógico
	proximoNodo := s.Nodo.MejorSalto(args.Clave)
	if proximoNodo == s.Nodo.Direccion {
		return fmt.Errorf("bucle de ruteo en Nodo %d al procesar clave %d", s.Nodo.ID, args.Clave)
	}

	cliente, err := rpc.DialHTTP("tcp", proximoNodo)
	if err != nil {
		return fmt.Errorf("falla de red al forwardear almacenamiento hacia %s: %v", proximoNodo, err)
	}
	defer cliente.Close()

	return cliente.Call("ServicioChord.Almacenar", args, resp)
}

// TODO 14: Implementar Obtener (RPC).
// Si el nodo es responsable, devolver local; si no, forwardea via MejorSalto.
func (s *ServicioChord) Obtener(args ArgsLookup, resp *RespLookup) error {
	if s.Nodo.EsResponsable(args.Clave) {
		valor, encontrado := s.Nodo.Obtener(args.Clave)
		resp.Valor = valor
		resp.Encontrado = encontrado
		resp.NodoID = s.Nodo.ID
		resp.NodoResponsable = s.Nodo.Direccion
		return nil
	}

	// No somos responsables: Lookup recursivo por la Finger Table
	proximoNodo := s.Nodo.MejorSalto(args.Clave)
	if proximoNodo == s.Nodo.Direccion {
		return fmt.Errorf("falla de ruteo: clave %d inalcanzable", args.Clave)
	}

	cliente, err := rpc.DialHTTP("tcp", proximoNodo)
	if err != nil {
		return fmt.Errorf("falla de red al forwardear lookup hacia %s: %v", proximoNodo, err)
	}
	defer cliente.Close()

	return cliente.Call("ServicioChord.Obtener", args, resp)
}
