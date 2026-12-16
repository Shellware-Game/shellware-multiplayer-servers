package main

import (
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/gorilla/websocket" //websockets :drool-emoji:
	"github.com/xiaonanln/goworld/engine/common"
	"github.com/xiaonanln/goworld/engine/netutil"
	"github.com/xiaonanln/goworld/engine/proto"
)

const (
	MT_SET_CLIENT_CLIENTID           proto.MsgType = 2001
	MT_SYNC_POSITION_YAW_FROM_CLIENT proto.MsgType = 47
	MT_SYNC_POSITION_YAW_ON_CLIENTS  proto.MsgType = 1518
	MT_CHAT_FROM_CLIENT              proto.MsgType = 2002
	MT_CHAT_ON_CLIENTS               proto.MsgType = 2003
	MT_PLAYER_INFO_ON_CLIENTS        proto.MsgType = 2004
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type Client struct {
	id         common.ClientID
	conn       *websocket.Conn
	connected  bool
	position   [3]float32
	yaw        float32
	server     *Server
	room       string
	username   string
	authCode   string
	shirtURL   string
	pantsURL   string
	color      string
	shirtScale float32
	pantsScale float32
	sendMu     sync.Mutex
}

type Room struct {
	clients   map[common.ClientID]*Client
	authority common.ClientID
	maxSize   int
}

type Server struct {
	clients     map[common.ClientID]*Client
	rooms       map[string]*Room
	clientsMu   sync.RWMutex
	authority   common.ClientID
	mux         *http.ServeMux
	clientPool  sync.Pool
	authSecret  []byte
	ticketMu    sync.Mutex
	usedTickets map[string]int64
}

func NewServer() *Server {
	s := &Server{
		clients:     make(map[common.ClientID]*Client),
		rooms:       make(map[string]*Room),
		mux:         http.NewServeMux(),
		authSecret:  []byte(os.Getenv("SHELLWARE_MULTIPLAYER_AUTH_SECRET")),
		usedTickets: make(map[string]int64),
	}
	s.clientPool.New = func() interface{} {
		return make([]clientEntry, 0, 32)
	}
	return s
}

type clientEntry struct {
	id       common.ClientID
	position [3]float32
	yaw      float32
}

type appearanceEntry struct {
	connection *Client
	id         common.ClientID
	position   [3]float32
	yaw        float32
	username   string
	authCode   string
	shirtURL   string
	pantsURL   string
	color      string
	shirtScale float32
	pantsScale float32
}

func (s *Server) Run(addr string) error {
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})
	s.mux.HandleFunc("/ws", s.handleWS)
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})
	log.Printf("Goworld websocket server listening on %s", addr)
	return http.ListenAndServe(addr, s.mux)
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	ticket := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	claims, err := verifyPlayerTicket(ticket, s.authSecret, time.Now())
	if err != nil {
		http.Error(w, "valid multiplayer ticket required", http.StatusUnauthorized)
		return
	}
	if suppliedUsername := r.URL.Query().Get("username"); suppliedUsername != "" && suppliedUsername != claims.Username {
		http.Error(w, "ticket username mismatch", http.StatusUnauthorized)
		return
	}
	if suppliedCode := r.URL.Query().Get("authCode"); suppliedCode != "" && suppliedCode != claims.Code {
		http.Error(w, "ticket auth code mismatch", http.StatusUnauthorized)
		return
	}
	shirtURL := r.URL.Query().Get("shirt")
	pantsURL := r.URL.Query().Get("pants")
	if !validClothingURL(shirtURL) || !validClothingURL(pantsURL) {
		http.Error(w, "invalid clothing image URL", http.StatusBadRequest)
		return
	}
	color := r.URL.Query().Get("color")
	if !colorPattern.MatchString(color) {
		color = "#66c943"
	}
	shirtScale := parseTextureScale(r.URL.Query().Get("shirtScale"))
	pantsScale := parseTextureScale(r.URL.Query().Get("pantsScale"))
	roomName := r.URL.Query().Get("room")
	if roomName == "" {
		roomName = "public"
	}
	maxSize := 25
	if value := r.URL.Query().Get("max"); value != "" {
		var parsed int
		if _, err := fmt.Sscanf(value, "%d", &parsed); err == nil && parsed > 0 {
			if parsed > 25 {
				parsed = 25
			}
			maxSize = parsed
		}
	}
	if !s.consumeTicket(claims) {
		http.Error(w, "multiplayer ticket already used", http.StatusUnauthorized)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("websocket upgrade error: %v", err)
		return
	}

	id := common.ClientID(common.GenClientID())

	s.clientsMu.Lock()
	room := s.rooms[roomName]
	if room == nil {
		room = &Room{clients: make(map[common.ClientID]*Client), maxSize: maxSize}
		s.rooms[roomName] = room
	}
	if len(room.clients) >= room.maxSize {
		s.clientsMu.Unlock()
		conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseTryAgainLater, "server full"), time.Now().Add(time.Second))
		conn.Close()
		return
	}
	isAuthority := room.authority.IsNil()
	if isAuthority {
		room.authority = id
	}
	s.clientsMu.Unlock()

	client := &Client{
		id:         id,
		conn:       conn,
		connected:  true,
		server:     s,
		room:       roomName,
		username:   claims.Username,
		authCode:   claims.Code,
		shirtURL:   shirtURL,
		pantsURL:   pantsURL,
		color:      strings.ToUpper(color),
		shirtScale: shirtScale,
		pantsScale: pantsScale,
	}

	s.clientsMu.Lock()
	s.clients[id] = client
	room.clients[id] = client
	s.clientsMu.Unlock()

	log.Printf("Client %s connected (authority=%v) (%d total)", id, isAuthority, s.clientCount())

	s.sendWelcome(client, isAuthority)
	s.broadcastAppearance(roomName)

	for client.connected {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("recv error from %s: %v", id, err)
			}
			break
		}

		if len(message) < 6 {
			log.Printf("message too short from %s: %d bytes", id, len(message))
			continue
		}

		msgType := proto.MsgType(binary.LittleEndian.Uint16(message[4:6]))
		body := message[6:]

		switch msgType {
		case MT_SYNC_POSITION_YAW_FROM_CLIENT:
			if len(body) < common.ENTITYID_LENGTH+16 {
				continue
			}
			_ = common.EntityID(body[:common.ENTITYID_LENGTH])
			x := readFloat32(body[common.ENTITYID_LENGTH:])
			y := readFloat32(body[common.ENTITYID_LENGTH+4:])
			z := readFloat32(body[common.ENTITYID_LENGTH+8:])
			yaw := readFloat32(body[common.ENTITYID_LENGTH+12:])

			s.clientsMu.Lock()
			client.position = [3]float32{x, y, z}
			client.yaw = yaw
			s.clientsMu.Unlock()

			s.broadcastPosition(client.id)
		case MT_CHAT_FROM_CLIENT:
			if len(body) < 2 {
				continue
			}
			msgLen := binary.LittleEndian.Uint16(body[:2])
			if len(body) < 2+int(msgLen) {
				continue
			}
			msg := string(body[2 : 2+msgLen])
			s.broadcastChat(client.id, msg)
		}
	}

	client.connected = false
	conn.Close()

	s.clientsMu.Lock()
	delete(s.clients, id)
	if room := s.rooms[roomName]; room != nil {
		delete(room.clients, id)
		if room.authority == id {
			room.authority = ""
			for otherID := range room.clients {
				room.authority = otherID
				break
			}
		}
	}
	s.clientsMu.Unlock()
	s.broadcastAppearance(roomName)

	log.Printf("Client %s disconnected (%d total)", id, s.clientCount())
}

func (s *Server) consumeTicket(claims playerTicketClaims) bool {
	s.ticketMu.Lock()
	defer s.ticketMu.Unlock()
	now := time.Now().Unix()
	for id, expires := range s.usedTickets {
		if expires <= now {
			delete(s.usedTickets, id)
		}
	}
	if _, used := s.usedTickets[claims.ID]; used {
		return false
	}
	s.usedTickets[claims.ID] = claims.Expires
	return true
}

func parseTextureScale(value string) float32 {
	scale, err := strconv.ParseFloat(value, 32)
	if err != nil || math.IsNaN(scale) || math.IsInf(scale, 0) || scale < 0.5 || scale > 2 {
		return 1
	}
	return float32(scale)
}

func validClothingURL(raw string) bool {
	if raw == "" {
		return true
	}
	if len(raw) > 2048 {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.User != nil {
		return false
	}
	if strings.EqualFold(parsed.Scheme, "https") {
		return true
	}
	localHost := strings.EqualFold(parsed.Hostname(), "localhost") || parsed.Hostname() == "127.0.0.1" || parsed.Hostname() == "::1"
	return strings.EqualFold(parsed.Scheme, "http") && localHost
}

func (s *Server) sendWelcome(c *Client, isAuthority bool) {
	pkt := netutil.NewPacket()
	pkt.AppendUint16(uint16(MT_SET_CLIENT_CLIENTID))
	pkt.AppendClientID(c.id)
	pkt.AppendBool(isAuthority)
	data := packetWireBytes(pkt)
	pkt.Release()
	c.sendBytes(data)
}

func (s *Server) broadcastPosition(senderID common.ClientID) {
	entries := s.clientPool.Get().([]clientEntry)
	entries = entries[:0]
	sender := s.clientByID(senderID)
	if sender == nil {
		return
	}
	room := s.roomByName(sender.room)
	if room == nil {
		return
	}
	s.clientsMu.RLock()
	for id, c := range room.clients {
		entries = append(entries, clientEntry{
			id:       id,
			position: c.position,
			yaw:      c.yaw,
		})
	}
	s.clientsMu.RUnlock()

	pkt := netutil.NewPacket()
	pkt.AppendUint16(uint16(MT_SYNC_POSITION_YAW_ON_CLIENTS))
	pkt.AppendUint32(uint32(len(entries)))
	for _, other := range entries {
		pkt.AppendClientID(other.id)
		pkt.AppendFloat32(other.position[0])
		pkt.AppendFloat32(other.position[1])
		pkt.AppendFloat32(other.position[2])
		pkt.AppendFloat32(other.yaw)
	}
	data := packetWireBytes(pkt)
	pkt.Release()

	s.clientsMu.RLock()
	for _, c := range room.clients {
		c.sendBytes(data)
	}
	s.clientsMu.RUnlock()

	s.clientPool.Put(entries)
}

func (s *Server) broadcastAppearance(roomName string) {
	s.clientsMu.RLock()
	room := s.rooms[roomName]
	if room == nil {
		s.clientsMu.RUnlock()
		return
	}
	clients := make([]appearanceEntry, 0, len(room.clients))
	for _, client := range room.clients {
		clients = append(clients, appearanceEntry{
			connection: client,
			id:         client.id,
			position:   client.position,
			yaw:        client.yaw,
			username:   client.username,
			authCode:   client.authCode,
			shirtURL:   client.shirtURL,
			pantsURL:   client.pantsURL,
			color:      client.color,
			shirtScale: client.shirtScale,
			pantsScale: client.pantsScale,
		})
	}
	s.clientsMu.RUnlock()
	if len(clients) == 0 {
		return
	}

	pkt := netutil.NewPacket()
	pkt.AppendUint16(uint16(MT_PLAYER_INFO_ON_CLIENTS))
	pkt.AppendUint32(uint32(len(clients)))
	for _, client := range clients {
		pkt.AppendClientID(client.id)
		pkt.AppendFloat32(client.position[0])
		pkt.AppendFloat32(client.position[1])
		pkt.AppendFloat32(client.position[2])
		pkt.AppendFloat32(client.yaw)
		pkt.AppendVarStr(client.username)
		pkt.AppendVarStr(client.authCode)
		pkt.AppendVarStr(client.shirtURL)
		pkt.AppendVarStr(client.pantsURL)
		pkt.AppendVarStr(client.color)
		pkt.AppendFloat32(client.shirtScale)
		pkt.AppendFloat32(client.pantsScale)
	}
	data := packetWireBytes(pkt)
	pkt.Release()
	for _, client := range clients {
		client.connection.sendBytes(data)
	}
}

func (s *Server) broadcastChat(senderID common.ClientID, msg string) {
	sender := s.clientByID(senderID)
	if sender == nil {
		return
	}
	room := s.roomByName(sender.room)
	if room == nil {
		return
	}
	s.clientsMu.RLock()
	clients := make([]*Client, 0, len(room.clients))
	for _, c := range room.clients {
		clients = append(clients, c)
	}
	s.clientsMu.RUnlock()

	pkt := netutil.NewPacket()
	pkt.AppendUint16(uint16(MT_CHAT_ON_CLIENTS))
	pkt.AppendClientID(senderID)
	pkt.AppendVarStr(msg)
	data := packetWireBytes(pkt)
	pkt.Release()

	for _, c := range clients {
		c.sendBytes(data)
	}
}

func (s *Server) clientCount() int {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	return len(s.clients)
}

func (s *Server) clientByID(id common.ClientID) *Client {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	return s.clients[id]
}

func (s *Server) roomByName(name string) *Room {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	return s.rooms[name]
}

func (c *Client) sendBytes(data []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return c.conn.WriteMessage(websocket.BinaryMessage, data)
}

func packetWireBytes(pkt *netutil.Packet) []byte {
	plen := pkt.GetPayloadLen()
	payload := pkt.Payload()
	out := make([]byte, 4+plen)
	binary.LittleEndian.PutUint32(out[:4], plen)
	copy(out[4:], payload)
	return out
}

func readFloat32(b []byte) float32 {
	bits := binary.LittleEndian.Uint32(b)
	return *(*float32)(unsafe.Pointer(&bits))
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "15001"
	}
	srv := NewServer()
	log.Fatal(srv.Run(":" + port))
}
