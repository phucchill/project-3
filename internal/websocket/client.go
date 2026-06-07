package websocket

import (
	"encoding/json"
	"log"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait      = 5 * time.Second
	pongWait       = 30 * time.Second
	pingPeriod     = (pongWait * 8) / 10
	maxMessageSize = 4 * 1024
	sendBufferSize = 64
)

// allowedTypes là tập message type FE được phép gửi lên server.
// Việc kiểm tra quyền host/user được thực hiện ở Hub, không phải ở đây.
var allowedTypes = map[string]bool{
	"SYNC_PLAY":     true, // chỉ host — Hub sẽ từ chối nếu không phải host
	"SYNC_PAUSE":    true,
	"SYNC_SEEK":     true,
	"SYNC_PROGRESS": true,
	"CHAT":          true, // tất cả user đều được chat
	"JOIN_APPROVE":  true, // Thêm cho tính năng phê duyệt tham gia phòng
	"JOIN_REJECT":   true, // Thêm cho tính năng từ chối tham gia phòng
}

type Client struct {
	Hub      *Hub
	Conn     *websocket.Conn
	Send     chan []byte
	UserID   string
	UserName string
	RoomID   string

	// 1. Thêm 2 field RoomType và Privacy vào struct Client
	RoomType string
	Privacy  string
}

// NewClient khởi tạo một Client mới với đầy đủ thông tin phòng
func NewClient(hub *Hub, conn *websocket.Conn, userID, userName, roomID, roomType, privacy string) *Client {
	return &Client{
		Hub:      hub,
		Conn:     conn,
		Send:     make(chan []byte, sendBufferSize),
		UserID:   userID,
		UserName: userName,
		RoomID:   roomID,
		RoomType: roomType,
		Privacy:  privacy,
	}
}

// ReadPump đọc message từ WebSocket connection và đẩy vào Hub.Broadcast
func (c *Client) ReadPump() {
	defer func() {
		c.Hub.Unregister <- c
		c.Conn.Close()
		log.Printf("[Client] ReadPump kết thúc: userID=%s", c.UserID)
	}()

	c.Conn.SetReadLimit(maxMessageSize)
	_ = c.Conn.SetReadDeadline(time.Now().Add(pongWait))

	c.Conn.SetPongHandler(func(string) error {
		return c.Conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, raw, err := c.Conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err,
				websocket.CloseGoingAway,
				websocket.CloseAbnormalClosure,
			) {
				log.Printf("[Client] Lỗi bất ngờ userID=%s: %v", c.UserID, err)
			}
			return
		}

		var msg Message
		if err := json.Unmarshal(raw, &msg); err != nil {
			log.Printf("[Client] JSON parse error userID=%s: %v", c.UserID, err)
			continue
		}

		// Ghi đè để tránh client giả mạo senderID / roomID
		msg.SenderID = c.UserID
		msg.RoomID = c.RoomID

		if !allowedTypes[msg.Type] {
			log.Printf("[Client] Type không hợp lệ từ %s: %q", c.UserID, msg.Type)
			continue
		}

		select {
		case c.Hub.Broadcast <- msg:
		default:
			log.Printf("[Client] Broadcast channel đầy, drop message từ %s", c.UserID)
		}
	}
}

// WritePump ghi message từ kênh Send ra WebSocket connection
func (c *Client) WritePump() {
	ticker := time.NewTicker(pingPeriod)

	defer func() {
		ticker.Stop()
		c.Conn.Close()
		log.Printf("[Client] WritePump kết thúc: userID=%s", c.UserID)
	}()

	for {
		select {
		case payload, ok := <-c.Send:
			_ = c.Conn.SetWriteDeadline(time.Now().Add(writeWait))

			if !ok {
				_ = c.Conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			w, err := c.Conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}

			_, _ = w.Write(payload)

			// Gộp các message đang chờ trong buffer vào cùng 1 frame (tối ưu network)
			pending := len(c.Send)
			for i := 0; i < pending; i++ {
				_, _ = w.Write([]byte("\n"))
				_, _ = w.Write(<-c.Send)
			}

			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			_ = c.Conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}