package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"sd-descubrimiento/pkg/dht"
	"sd-descubrimiento/pkg/gossip"
)

var (
	idNodo      string
	idNum       int
	puertoHTTP  string
	puertoRPC   string
	pares       map[int]string
	gossipNodo  *gossip.NodoGossip
	chordNodo   *dht.NodoChord
	miDireccion string
)

func main() {
	idNodo = os.Getenv("NODO_ID")
	if idNodo == "" {
		idNodo = "1"
	}
	puertoHTTP = os.Getenv("HTTP_PORT")
	if puertoHTTP == "" {
		puertoHTTP = "8080"
	}
	puertoRPC = os.Getenv("RPC_PORT")
	if puertoRPC == "" {
		puertoRPC = "5000"
	}

	pares = parsearPares(os.Getenv("PEERS"))
	idNum, _ = strconv.Atoi(idNodo)
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "localhost"
	}
	miDireccion = fmt.Sprintf("%s:%s", hostname, puertoRPC)

	// Inicializar nodos
	gossipNodo = gossip.NuevoNodo(idNum, miDireccion)

	seed := os.Getenv("SEED")
	if seed != "" {
		// Resolver la Direccion canónica del seed via Identificarse para
		// evitar duplicados en la membresía. Si falla, usar el seed crudo.
		c, err := rpc.DialHTTP("tcp", seed)
		if err == nil {
			var ri gossip.RespIdentificacion
			if c.Call("ServicioGossip.Identificarse", gossip.ArgsVacio{}, &ri) == nil && ri.Direccion != "" {
				gossipNodo.Unirse(ri.Direccion)
			} else {
				gossipNodo.Unirse(seed)
			}
			c.Close()
		} else {
			gossipNodo.Unirse(seed)
		}
	}

	// TODO 15: inicializar chordNodo con sucesor y predecesor calculados
	// a partir de NODO_ID y PEERS (IDs ordenados en el anillo 0-255).
	// Agregamos nuestro propio nodo inicial al mapa de configuración estática PEERS
	pares[idNum] = miDireccion

	var idsPEERS []int
	for id := range pares {
		idsPEERS = append(idsPEERS, id)
	}
	sort.Ints(idsPEERS)

	nPeers := len(idsPEERS)
	miIdx := 0
	for i, v := range idsPEERS {
		if v == idNum {
			miIdx = i
			break
		}
	}

	// Calculamos vecinos estáticos iniciales usando aritmética modular sobre el slice
	idPredInicial := idsPEERS[(miIdx-1+nPeers)%nPeers]
	idSucInicial := idsPEERS[(miIdx+1)%nPeers]

	chordNodo = dht.NuevoNodo(
		idNum,
		miDireccion,
		pares[idSucInicial],
		idSucInicial,
		pares[idPredInicial],
		idPredInicial,
	)

	// Endpoints HTTP
	http.HandleFunc("/estado", manejadorEstado)
	http.HandleFunc("/almacenar", manejadorAlmacenar)
	http.HandleFunc("/buscar", manejadorBuscar)

	// Servicio RPC
	// TODO: registrar el servicio RPC para Gossip y DHT
	go iniciarRPC()

	// Loop anti-entropia
	go bucleAntiEntropia()

	// Loop estabilización del anillo Chord (cada 10 segundos)
	go bucleEstabilizacionChord()

	addr := ":" + puertoHTTP
	fmt.Printf("[NODO %s] Escuchando HTTP en %s, RPC en %s\n", idNodo, addr, puertoRPC)
	log.Fatal(http.ListenAndServe(addr, nil))
}

// parsearPares parsea los valores pasados como argumentos desde el shell
func parsearPares(peersEnv string) map[int]string {
	resultado := make(map[int]string)
	if peersEnv == "" {
		return resultado
	}
	partes := strings.Split(peersEnv, ",")
	for _, p := range partes {
		kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
		if len(kv) != 2 {
			continue
		}
		id, err := strconv.Atoi(kv[0])
		if err != nil {
			continue
		}
		resultado[id] = kv[1]
	}
	return resultado
}

// TODO 16: Implementar iniciarRPC.
// Debe crear un listener TCP en puertoRPC, registrar un servicio RPC
// que maneje intercambios de Gossip y lookups de DHT, y atender conexiones.
func iniciarRPC() {
	sg := &gossip.ServicioGossip{Nodo: gossipNodo}
	sc := &dht.ServicioChord{Nodo: chordNodo}

	err := rpc.Register(sg)
	if err != nil {
		log.Fatalf("Error registrando servicio RPC Gossip: %v", err)
	}
	err = rpc.Register(sc)
	if err != nil {
		log.Fatalf("Error registrando servicio RPC Chord: %v", err)
	}

	rpc.HandleHTTP()

	listener, err := net.Listen("tcp", ":"+puertoRPC)
	if err != nil {
		log.Fatalf("Error en listener RPC TCP: %v", err)
	}

	err = http.Serve(listener, nil)
	if err != nil {
		log.Fatalf("Error sirviendo peticiones RPC: %v", err)
	}
}

// TODO 17: Implementar bucleAntiEntropia.
// Cada 5 segundos, obtener un par con gossipNodo.AntiEntropia().
// Si hay par, conectarse via RPC, intercambiar miembros y fusionar.
func bucleAntiEntropia() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		destino := gossipNodo.AntiEntropia()
		if destino == "" {
			continue
		}

		cliente, err := rpc.DialHTTP("tcp", destino)
		if err != nil {
			continue
		}

		req := gossip.Intercambio{
			Remitente: miDireccion,
			Miembros:  gossipNodo.ObtenerMiembros(),
		}
		var resp gossip.Intercambio

		err = cliente.Call("ServicioGossip.Intercambiar", req, &resp)
		if err == nil {
			gossipNodo.FusionarMiembros(resp.Miembros)
		}
		cliente.Close()
	}
}

// TODO 18: Implementar manejadorEstado.
// GET /estado devuelve JSON con node_id, miembros y finger_table.
func manejadorEstado(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	// Convertimos los targets de la Finger Table de Chord a slices legibles de strings
	var fingers []string
	if chordNodo != nil {
		for i := 0; i < 3; i++ {
			if chordNodo.FingerTable[i] != "" {
				fingers = append(fingers, fmt.Sprintf("FT[%d]=%s (ID:%d)", i, chordNodo.FingerTable[i], chordNodo.FingerTableIDs[i]))
			}
		}
	}

	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id":      idNodo,
		"miembros":     gossipNodo.ObtenerMiembros(),
		"finger_table": fingers,
	})
}

// TODO 19: Implementar manejadorAlmacenar.
// POST /almacenar recibe JSON {"clave": int, "valor": string}.
// Si el nodo es responsable (chordNodo.EsResponsable), almacenar localmente.
// Si no, reenviar al sucesor via RPC.
func manejadorAlmacenar(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Método no permitido", http.StatusMethodNotAllowed)
		return
	}

	var solicitud struct {
		Clave int    `json:"clave"`
		Valor string `json:"valor"`
	}

	err := json.NewDecoder(r.Body).Decode(&solicitud)
	if err != nil {
		http.Error(w, "JSON inválido", http.StatusBadRequest)
		return
	}

	args := dht.ArgsStore{
		Clave: solicitud.Clave,
		Valor: solicitud.Valor,
	}
	var resp dht.RespStore

	// Delegamos la validación o el ruteo directo en cadena a la interfaz del ServicioChord RPC
	sc := &dht.ServicioChord{Nodo: chordNodo}
	err = sc.Almacenar(args, &resp)
	if err != nil {
		http.Error(w, fmt.Sprintf("Falla interna en almacenamiento Chord: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":               "exito",
		"clave_guardada":       solicitud.Clave,
		"responsable_id":       resp.NodoID,
		"responsable_endpoint": resp.NodoResponsable,
	})
}

// TODO 20: Implementar manejadorBuscar.
// GET /buscar?clave=X
// Si responsable, devolver valor. Si no, reenviar o redirigir.
func manejadorBuscar(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Método no permitido", http.StatusMethodNotAllowed)
		return
	}

	claveStr := r.URL.Query().Get("clave")
	clave, err := strconv.Atoi(claveStr)
	if err != nil {
		http.Error(w, "El parámetro 'clave' numérico es requerido", http.StatusBadRequest)
		return
	}

	args := dht.ArgsLookup{Clave: clave}
	var resp dht.RespLookup

	// Usamos el servicio Chord para que aplique Lookup distribuido por Finger Table
	sc := &dht.ServicioChord{Nodo: chordNodo}
	err = sc.Obtener(args, &resp)
	if err != nil {
		http.Error(w, fmt.Sprintf("Error en Lookup de red Chord: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"clave":          clave,
		"encontrado":     resp.Encontrado,
		"valor":          resp.Valor,
		"responsable_id": resp.NodoID,
		"nodo_atendido":  resp.NodoResponsable,
	})
}

// bucleEstabilizacionChord recalcula el anillo Chord cada 10 segundos.
// Consulta a todos los miembros descubiertos por Gossip via RPC
// (ServicioGossip.Identificarse) para obtener su ID lógico y Direccion
// canónica, luego reordena los IDs y recalcula sucesor/predecesor.
// Si un miembro deja de responder (crash), se excluye del recalculo y
// el anillo se auto-repara en ~10s. Si Gossip descubre un nuevo nodo,
// entra al anillo en la proxima estabilización.
func bucleEstabilizacionChord() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		if chordNodo == nil {
			continue
		}
		miembros := gossipNodo.ObtenerMiembros()
		conocidos := map[int]string{idNum: miDireccion}
		for _, dir := range miembros {
			if dir == miDireccion {
				continue
			}
			c, err := rpc.DialHTTP("tcp", dir)
			if err != nil {
				continue
			}
			var ri gossip.RespIdentificacion
			if c.Call("ServicioGossip.Identificarse", gossip.ArgsVacio{}, &ri) == nil {
				conocidos[ri.ID] = ri.Direccion
			}
			c.Close()
		}
		ids := []int{}
		for id := range conocidos {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		n := len(ids)
		miIdx := 0
		for i, v := range ids {
			if v == idNum {
				miIdx = i
				break
			}
		}
		predID := ids[(miIdx-1+n)%n]
		sucID := ids[(miIdx+1)%n]
		if n == 1 || predID == idNum {
			chordNodo.ActualizarAnillo(miDireccion, idNum, miDireccion, idNum)
		} else {
			chordNodo.ActualizarAnillo(conocidos[sucID], sucID, conocidos[predID], predID)
		}
		fmt.Printf("[NODO %s] Estabilización Chord: anillo=%v pred=%d suc=%d\n",
			idNodo, ids, predID, sucID)
	}
}
