package model

import (
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// ─── Song Queue ───────────────────────────────────────────────────────────────

type SongQueueItem struct {
	ID              string    `bson:"id"              json:"id"`
	Title           string    `bson:"title"           json:"title"`
	Artist          string    `bson:"artist"          json:"artist"`
	SongURL         string    `bson:"songUrl"         json:"songUrl"`
	RequestedBy     string    `bson:"requestedBy"     json:"requestedBy"`
	RequestedByName string    `bson:"requestedByName" json:"requestedByName"`
	AddedAt         time.Time `bson:"addedAt"         json:"addedAt"`
}

// ─── Mic ──────────────────────────────────────────────────────────────────────

type MicRequest struct {
	UserID      string    `bson:"userId"      json:"userId"`
	UserName    string    `bson:"userName"    json:"userName"`
	RequestedAt time.Time `bson:"requestedAt" json:"requestedAt"`
}

// ─── Gift ─────────────────────────────────────────────────────────────────────

type GiftEvent struct {
	ID           primitive.ObjectID `bson:"_id,omitempty"  json:"id"`
	RoomID       string             `bson:"roomId"         json:"roomId"`
	FromUserID   string             `bson:"fromUserId"     json:"fromUserId"`
	FromUserName string             `bson:"fromUserName"   json:"fromUserName"`
	ToUserID     string             `bson:"toUserId"       json:"toUserId"`
	ToUserName   string             `bson:"toUserName"     json:"toUserName"`
	GiftType     string             `bson:"giftType"       json:"giftType"`
	GiftEmoji    string             `bson:"giftEmoji"      json:"giftEmoji"`
	GiftName     string             `bson:"giftName"       json:"giftName"`
	Quantity     int                `bson:"quantity"       json:"quantity"`
	CreatedAt    time.Time          `bson:"createdAt"      json:"createdAt"`
}

// ─── PK Battle ────────────────────────────────────────────────────────────────

type PKVote struct {
	VoterID string `bson:"voterId" json:"voterId"`
	Side    string `bson:"side"    json:"side"` // "challenger" | "opponent"
}

type PKBattle struct {
	ID             primitive.ObjectID `bson:"_id,omitempty"    json:"id"`
	RoomID         string             `bson:"roomId"           json:"roomId"`
	ChallengerID   string             `bson:"challengerId"     json:"challengerId"`
	ChallengerName string             `bson:"challengerName"   json:"challengerName"`
	OpponentID     string             `bson:"opponentId"       json:"opponentId"`
	OpponentName   string             `bson:"opponentName"     json:"opponentName"`
	ChallengerVotes int               `bson:"challengerVotes"  json:"challengerVotes"`
	OpponentVotes  int                `bson:"opponentVotes"    json:"opponentVotes"`
	Votes          []PKVote           `bson:"votes"            json:"votes"`
	WinnerID       string             `bson:"winnerId"         json:"winnerId"`
	WinnerName     string             `bson:"winnerName"       json:"winnerName"`
	StartedAt      time.Time          `bson:"startedAt"        json:"startedAt"`
	EndsAt         time.Time          `bson:"endsAt"           json:"endsAt"`
	EndedAt        *time.Time         `bson:"endedAt"          json:"endedAt,omitempty"`
	Done           bool               `bson:"done"             json:"done"`
}

// HasVoted kiểm tra user đã vote chưa
func (pk *PKBattle) HasVoted(voterID string) bool {
	for _, v := range pk.Votes {
		if v.VoterID == voterID {
			return true
		}
	}
	return false
}

// AddVote thêm vote và cập nhật số đếm, trả về false nếu đã vote rồi
func (pk *PKBattle) AddVote(voterID, side string) bool {
	if pk.HasVoted(voterID) {
		return false
	}
	pk.Votes = append(pk.Votes, PKVote{VoterID: voterID, Side: side})
	if side == "challenger" {
		pk.ChallengerVotes++
	} else {
		pk.OpponentVotes++
	}
	return true
}

// Resolve tính winner và đánh dấu Done
func (pk *PKBattle) Resolve() {
	now := time.Now()
	pk.EndedAt = &now
	pk.Done = true

	if pk.ChallengerVotes >= pk.OpponentVotes {
		pk.WinnerID = pk.ChallengerID
		pk.WinnerName = pk.ChallengerName
	} else {
		pk.WinnerID = pk.OpponentID
		pk.WinnerName = pk.OpponentName
	}
}