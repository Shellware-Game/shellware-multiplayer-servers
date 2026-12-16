package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xiaonanln/goworld/engine/common"
	"github.com/xiaonanln/goworld/engine/netutil"
	"github.com/xiaonanln/goworld/engine/proto"
)

const smokeAuthSecret = "smoke-test-auth-secret-must-be-at-least-32-bytes"

var smokeTicketID uint64

type smokeTicketClaims struct {
	UserID   int    `json:"uid"`
	Username string `json:"username"`
	Code     string `json:"code"`
	Expires  int64  `json:"exp"`
	ID       string `json:"jti"`
}

func startSmokeServer(t *testing.T, addr string) {
	t.Helper()
	t.Setenv("SHELLWARE_MULTIPLAYER_AUTH_SECRET", smokeAuthSecret)
	srv := NewServer()
	go srv.Run(addr)
	time.Sleep(200 * time.Millisecond)
}

func smokeTicket(t *testing.T) string {
	t.Helper()
	claims := smokeTicketClaims{
		UserID:   1,
		Username: "TestPlayer",
		Code:     "SW-ABCDEF",
		Expires:  time.Now().Add(time.Minute).Unix(),
		ID:       fmt.Sprintf("%032x", atomic.AddUint64(&smokeTicketID, 1)),
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(smokeAuthSecret))
	_, _ = mac.Write([]byte(encoded))
	return encoded + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func dialWS(t *testing.T, addr string) *websocket.Conn {
	t.Helper()
	return dialTicketWS(t, addr, smokeTicket(t))
}

func dialTicketWS(t *testing.T, addr, ticket string) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{}
	headers := http.Header{}
	headers.Set("Authorization", "Bearer "+ticket)
	conn, _, err := dialer.Dial("ws://"+addr+"/ws", headers)
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	return conn
}

func dialRoomWS(t *testing.T, addr, room string) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{}
	headers := http.Header{}
	headers.Set("Authorization", "Bearer "+smokeTicket(t))
	conn, _, err := dialer.Dial("ws://"+addr+"/ws?room="+room+"&max=25", headers)
	if err != nil {
		t.Fatalf("dial room ws: %v", err)
	}
	return conn
}

func recvWS(t *testing.T, conn *websocket.Conn) (proto.MsgType, []byte) {
	t.Helper()
	_, message, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("recv ws: %v", err)
	}
	if len(message) < 6 {
		t.Fatalf("message too short: %d bytes", len(message))
	}
	msgType := proto.MsgType(binary.LittleEndian.Uint16(message[4:6]))
	return msgType, message[6:]
}

func TestServerSendsWelcome(t *testing.T) {
	startSmokeServer(t, ":15099")

	conn := dialWS(t, "localhost:15099")
	defer conn.Close()

	msgType, body := recvWS(t, conn)
	if msgType != MT_SET_CLIENT_CLIENTID {
		t.Fatalf("expected welcome msgtype %d, got %d", MT_SET_CLIENT_CLIENTID, msgType)
	}
	id := common.ClientID(body[:common.CLIENTID_LENGTH])
	auth := body[common.CLIENTID_LENGTH] != 0
	if len(id) != common.CLIENTID_LENGTH {
		t.Fatalf("client id length %d, want %d", len(id), common.CLIENTID_LENGTH)
	}
	if !auth {
		t.Fatalf("first client should be authority")
	}
	fmt.Printf("smoke: got welcome id=%s auth=%v\n", id, auth)
	msgType, body = recvWS(t, conn)
	if msgType != MT_PLAYER_INFO_ON_CLIENTS || len(body) < 4 || binary.LittleEndian.Uint32(body[:4]) != 1 {
		t.Fatalf("expected one-player appearance snapshot, got type=%d body=%d bytes", msgType, len(body))
	}
	if !bytes.Contains(body, []byte("TestPlayer")) || !bytes.Contains(body, []byte("SW-ABCDEF")) {
		t.Fatal("appearance snapshot is missing the authenticated player identity")
	}
}

func TestServerRejectsMissingTicket(t *testing.T) {
	startSmokeServer(t, ":15102")
	conn, response, err := (&websocket.Dialer{}).Dial("ws://localhost:15102/ws", nil)
	if conn != nil {
		conn.Close()
	}
	if err == nil || response == nil || response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected unauthorized response for missing ticket, got response=%v err=%v", response, err)
	}
}

func TestServerRejectsReusedTicket(t *testing.T) {
	startSmokeServer(t, ":15103")
	ticket := smokeTicket(t)
	conn := dialTicketWS(t, "localhost:15103", ticket)
	recvWS(t, conn)
	conn.Close()
	_, response, err := (&websocket.Dialer{}).Dial("ws://localhost:15103/ws", http.Header{"Authorization": []string{"Bearer " + ticket}})
	if err == nil || response == nil || response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected unauthorized response for reused ticket, got response=%v err=%v", response, err)
	}
}

func TestServerBroadcastsPosition(t *testing.T) {
	startSmokeServer(t, ":15100")

	var c1, c2 *websocket.Conn

	c1 = dialWS(t, "localhost:15100")
	defer c1.Close()
	recvWS(t, c1) // welcome

	c2 = dialWS(t, "localhost:15100")
	defer c2.Close()
	msgType, body := recvWS(t, c2)
	c2ID := common.ClientID(body[:common.CLIENTID_LENGTH])
	_ = msgType
	_ = body[common.CLIENTID_LENGTH]
	msgType, body = recvWS(t, c2)
	if msgType != MT_PLAYER_INFO_ON_CLIENTS || len(body) < 4 || binary.LittleEndian.Uint32(body[:4]) != 2 {
		t.Fatalf("expected two-player appearance snapshot, got type=%d body=%d bytes", msgType, len(body))
	}

	// client 1 sends a position update
	pkt := netutil.NewPacket()
	pkt.AppendUint16(uint16(MT_SYNC_POSITION_YAW_FROM_CLIENT))
	pkt.AppendEntityID(common.EntityID("0000000000000000"))
	pkt.AppendFloat32(1)
	pkt.AppendFloat32(2)
	pkt.AppendFloat32(3)
	pkt.AppendFloat32(0)
	c1.WriteMessage(websocket.BinaryMessage, packetWireBytesForTest(pkt))
	pkt.Release()
	time.Sleep(200 * time.Millisecond)

	msgType, body = recvUntilWS(t, c2, MT_SYNC_POSITION_YAW_ON_CLIENTS)
	if msgType != MT_SYNC_POSITION_YAW_ON_CLIENTS {
		t.Fatalf("expected sync msgtype %d, got %d", MT_SYNC_POSITION_YAW_ON_CLIENTS, msgType)
	}
	count := binary.LittleEndian.Uint32(body[:4])
	if count != 2 {
		t.Fatalf("count = %d, want 2 (all clients)", count)
	}
	off := 4
	for i := uint32(0); i < count; i++ {
		_ = common.ClientID(body[off:])
		off += common.CLIENTID_LENGTH + 16
		fmt.Printf("smoke: c2 entry %d id=%s\n", i, c2ID)
	}
	_ = c1
}

func TestServerKeepsRoomsSeparate(t *testing.T) {
	startSmokeServer(t, ":15101")

	roomA1 := dialRoomWS(t, "localhost:15101", "game-a")
	defer roomA1.Close()
	recvWS(t, roomA1)

	roomA2 := dialRoomWS(t, "localhost:15101", "game-a")
	defer roomA2.Close()
	recvWS(t, roomA2)

	roomB := dialRoomWS(t, "localhost:15101", "game-b")
	defer roomB.Close()
	recvWS(t, roomB)

	pkt := netutil.NewPacket()
	pkt.AppendUint16(uint16(MT_SYNC_POSITION_YAW_FROM_CLIENT))
	pkt.AppendEntityID(common.EntityID("0000000000000000"))
	pkt.AppendFloat32(7)
	pkt.AppendFloat32(8)
	pkt.AppendFloat32(9)
	pkt.AppendFloat32(0)
	roomA1.WriteMessage(websocket.BinaryMessage, packetWireBytesForTest(pkt))
	pkt.Release()

	roomA2.SetReadDeadline(time.Now().Add(2 * time.Second))
	msgType, _ := recvUntilWS(t, roomA2, MT_SYNC_POSITION_YAW_ON_CLIENTS)
	if msgType != MT_SYNC_POSITION_YAW_ON_CLIENTS {
		t.Fatalf("room A did not receive room position, got %d", msgType)
	}

	roomB.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
	for {
		_, message, messageErr := roomB.ReadMessage()
		if messageErr != nil {
			break
		}
		if len(message) >= 6 {
			messageType := proto.MsgType(binary.LittleEndian.Uint16(message[4:6]))
			if messageType == MT_SYNC_POSITION_YAW_ON_CLIENTS {
				t.Fatal("a player in room B received room A's position")
			}
		}
	}
}

func recvUntilWS(t *testing.T, conn *websocket.Conn, expected proto.MsgType) (proto.MsgType, []byte) {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		msgType, body := recvWS(t, conn)
		if msgType == expected {
			return msgType, body
		}
		if msgType != MT_PLAYER_INFO_ON_CLIENTS {
			t.Fatalf("unexpected websocket message type %d while waiting for %d", msgType, expected)
		}
	}
}

func packetWireBytesForTest(pkt *netutil.Packet) []byte {
	plen := pkt.GetPayloadLen()
	payload := pkt.Payload()
	out := make([]byte, 4+plen)
	binary.LittleEndian.PutUint32(out[:4], plen)
	copy(out[4:], payload)
	return out
}
