package websocket

import (
	"sync"
	"time"

	model "music-room/internal/models"
)

// KTVState lưu trạng thái KTV in-memory cho một phòng.
// Được nhúng vào Room, bảo vệ bởi Hub.mu.
type KTVState struct {
	mu sync.RWMutex

	// Hàng đợi bài hát
	Queue []model.SongQueueItem

	// Mic
	MicRequests  []model.MicRequest
	ActiveMicUID string
	ActiveMicName string

	// PK
	ActivePK *model.PKBattle
}

// ─── Song Queue ───────────────────────────────────────────────────────────────

// AddSong thêm bài vào cuối hàng đợi.
// Trả về false nếu bài đã tồn tại (trùng ID).
func (k *KTVState) AddSong(item model.SongQueueItem) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	for _, s := range k.Queue {
		if s.ID == item.ID {
			return false
		}
	}

	if item.AddedAt.IsZero() {
		item.AddedAt = time.Now()
	}

	k.Queue = append(k.Queue, item)
	return true
}

// RemoveSong xóa bài theo ID.
// Trả về false nếu không tìm thấy.
func (k *KTVState) RemoveSong(id string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	for i, s := range k.Queue {
		if s.ID == id {
			k.Queue = append(k.Queue[:i], k.Queue[i+1:]...)
			return true
		}
	}
	return false
}

// NextSong lấy và xóa bài đầu tiên khỏi queue.
// Trả về nil nếu queue rỗng.
func (k *KTVState) NextSong() *model.SongQueueItem {
	k.mu.Lock()
	defer k.mu.Unlock()

	if len(k.Queue) == 0 {
		return nil
	}

	first := k.Queue[0]
	k.Queue = k.Queue[1:]
	return &first
}

// GetQueue trả về bản copy của queue (thread-safe).
func (k *KTVState) GetQueue() []model.SongQueueItem {
	k.mu.RLock()
	defer k.mu.RUnlock()

	cp := make([]model.SongQueueItem, len(k.Queue))
	copy(cp, k.Queue)
	return cp
}

// ─── Mic ──────────────────────────────────────────────────────────────────────

// AddMicRequest thêm yêu cầu mic.
// Trả về false nếu user đã có yêu cầu đang chờ.
func (k *KTVState) AddMicRequest(req model.MicRequest) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	// Không cho xin mic nếu đang giữ mic
	if k.ActiveMicUID == req.UserID {
		return false
	}

	for _, r := range k.MicRequests {
		if r.UserID == req.UserID {
			return false
		}
	}

	if req.RequestedAt.IsZero() {
		req.RequestedAt = time.Now()
	}

	k.MicRequests = append(k.MicRequests, req)
	return true
}

// ApproveMic duyệt mic cho user, xóa khỏi danh sách chờ.
// Trả về false nếu không tìm thấy user trong danh sách chờ.
func (k *KTVState) ApproveMic(userID, userName string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	found := false
	newList := k.MicRequests[:0]

	for _, r := range k.MicRequests {
		if r.UserID == userID {
			found = true
		} else {
			newList = append(newList, r)
		}
	}

	if !found {
		return false
	}

	k.MicRequests = newList
	k.ActiveMicUID = userID
	k.ActiveMicName = userName
	return true
}

// RejectMic từ chối yêu cầu mic, xóa khỏi danh sách chờ.
func (k *KTVState) RejectMic(userID string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	newList := k.MicRequests[:0]
	found := false

	for _, r := range k.MicRequests {
		if r.UserID == userID {
			found = true
		} else {
			newList = append(newList, r)
		}
	}

	k.MicRequests = newList
	return found
}

// ReleaseMic tắt mic của người đang giữ.
func (k *KTVState) ReleaseMic() (prevUID string) {
	k.mu.Lock()
	defer k.mu.Unlock()

	prevUID = k.ActiveMicUID
	k.ActiveMicUID = ""
	k.ActiveMicName = ""
	return
}

// GetMicRequests trả về bản copy danh sách yêu cầu mic.
func (k *KTVState) GetMicRequests() []model.MicRequest {
	k.mu.RLock()
	defer k.mu.RUnlock()

	cp := make([]model.MicRequest, len(k.MicRequests))
	copy(cp, k.MicRequests)
	return cp
}

// ─── PK ───────────────────────────────────────────────────────────────────────

// StartPK khởi động trận PK mới.
// Trả về false nếu đang có trận khác chưa xong.
func (k *KTVState) StartPK(battle *model.PKBattle) bool {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.ActivePK != nil && !k.ActivePK.Done {
		return false
	}

	k.ActivePK = battle
	return true
}

// VotePK thêm vote vào trận PK đang active.
// Trả về (ok bool, battle *PKBattle) — ok=false nếu không có trận hoặc đã vote.
func (k *KTVState) VotePK(voterID, side string) (bool, *model.PKBattle) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.ActivePK == nil || k.ActivePK.Done {
		return false, nil
	}

	ok := k.ActivePK.AddVote(voterID, side)
	return ok, k.ActivePK
}

// EndPK kết thúc trận PK, tính winner.
// Trả về battle đã resolve để lưu DB / broadcast.
func (k *KTVState) EndPK() *model.PKBattle {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.ActivePK == nil {
		return nil
	}

	k.ActivePK.Resolve()
	battle := k.ActivePK
	k.ActivePK = nil
	return battle
}

// GetActivePKSnapshot trả về bản copy PK hiện tại (hoặc nil).
func (k *KTVState) GetActivePKSnapshot() *model.PKBattle {
	k.mu.RLock()
	defer k.mu.RUnlock()

	if k.ActivePK == nil {
		return nil
	}

	cp := *k.ActivePK
	return &cp
}