package engine

import "github.com/brionac626/bustabit-backend/internal/domain"

// RoundPublic is the zero-leak external DTO for a round.
// CrashTimeMs is intentionally absent. CrashPointX100 and GameHash are strictly
// omitted unless State == CRASHED.
type RoundPublic struct {
	RoundID           int64             `json:"roundId"`
	State             domain.RoundState `json:"state"`
	BettingStartsAtMs int64             `json:"bettingStartsAtMs,omitempty"`
	BettingEndsAtMs   int64             `json:"bettingEndsAtMs,omitempty"`
	StartedAtMs       *int64            `json:"startedAtMs,omitempty"`
	CrashedAtMs       *int64            `json:"crashedAtMs,omitempty"`
	PreviousGameHash  string            `json:"previousGameHash,omitempty"`
	TerminatingHash   string            `json:"terminatingHash,omitempty"`
	CrashPointX100    *int64            `json:"crashPointX100,omitempty"`
	GameHash          string            `json:"gameHash,omitempty"`
	BetCount          int               `json:"betCount"`
	TotalWageredMinor int64             `json:"totalWageredMinor"`
}

// RoundPublicFromRecord converts an internal RoundRecord into a zero-leak RoundPublic DTO.
func RoundPublicFromRecord(r domain.RoundRecord, terminatingHash string) RoundPublic {
	dto := RoundPublic{
		RoundID:           r.RoundID,
		State:             r.State,
		BettingStartsAtMs: r.BettingStartsAtMs,
		BettingEndsAtMs:   r.BettingEndsAtMs,
		StartedAtMs:       copyInt64Ptr(r.StartedAtMs),
		CrashedAtMs:       copyInt64Ptr(r.CrashedAtMs),
		PreviousGameHash:  r.PreviousGameHash,
		TerminatingHash:   terminatingHash,
		BetCount:          r.BetCount,
		TotalWageredMinor: r.TotalWageredMinor,
	}
	if r.State == domain.RoundCrashed {
		cp := r.CrashPointX100
		dto.CrashPointX100 = &cp
		dto.GameHash = r.GameHash
	}
	return dto
}

// BetPublic exposes a player's bet to the room without revealing AutoCashoutX100.
type BetPublic struct {
	BetID         string           `json:"betId"`
	RoundID       *int64           `json:"roundId,omitempty"`
	UserID        string           `json:"userId"`
	Username      string           `json:"username"`
	IsBot         bool             `json:"isBot"`
	AmountMinor   int64            `json:"amountMinor"`
	Status        domain.BetStatus `json:"status"`
	CashoutX100   *int64           `json:"cashoutX100,omitempty"`
	PayoutMinor   int64            `json:"payoutMinor,omitempty"`
	ProfitMinor   int64            `json:"profitMinor,omitempty"`
	IsAutoCashout bool             `json:"isAutoCashout,omitempty"`
}

// MyBetPublic exposes the requesting player's own bet, including AutoCashoutX100.
type MyBetPublic struct {
	BetID           string           `json:"betId"`
	RoundID         *int64           `json:"roundId,omitempty"`
	AmountMinor     int64            `json:"amountMinor"`
	AutoCashoutX100 *int64           `json:"autoCashoutX100,omitempty"`
	Status          domain.BetStatus `json:"status"`
	CashoutX100     *int64           `json:"cashoutX100,omitempty"`
	PayoutMinor     int64            `json:"payoutMinor,omitempty"`
	ProfitMinor     int64            `json:"profitMinor,omitempty"`
	IsAutoCashout   bool             `json:"isAutoCashout,omitempty"`
}

// HistoryItem represents a completed crashed round for history bars and verification.
type HistoryItem struct {
	RoundID        int64  `json:"roundId"`
	CrashPointX100 int64  `json:"crashPointX100"`
	GameHash       string `json:"gameHash"`
}

// SnapshotDTO represents the authoritative zero-leak snapshot pushed on connect/reconnect.
type SnapshotDTO struct {
	ServerNowMs    int64         `json:"serverNowMs"`
	Round          *RoundPublic  `json:"round,omitempty"`
	ActiveBets     []BetPublic   `json:"activeBets"`
	MyBet          *MyBetPublic  `json:"myBet,omitempty"`
	MyQueuedBet    *MyBetPublic  `json:"myQueuedBet,omitempty"`
	MyBalanceMinor *int64        `json:"myBalanceMinor,omitempty"`
	RecentHistory  []HistoryItem `json:"recentHistory"`
}

func betPublicFromRecord(b domain.BetRecord) BetPublic {
	return BetPublic{
		BetID:         b.BetID,
		RoundID:       copyInt64Ptr(b.RoundID),
		UserID:        b.UserID,
		Username:      b.Username,
		IsBot:         b.IsBot,
		AmountMinor:   b.AmountMinor,
		Status:        b.Status,
		CashoutX100:   copyInt64Ptr(b.CashoutX100),
		PayoutMinor:   b.PayoutMinor,
		ProfitMinor:   b.ProfitMinor,
		IsAutoCashout: b.IsAutoCashout,
	}
}

func myBetPublicFromRecord(b domain.BetRecord) MyBetPublic {
	return MyBetPublic{
		BetID:           b.BetID,
		RoundID:         copyInt64Ptr(b.RoundID),
		AmountMinor:     b.AmountMinor,
		AutoCashoutX100: copyInt64Ptr(b.AutoCashoutX100),
		Status:          b.Status,
		CashoutX100:     copyInt64Ptr(b.CashoutX100),
		PayoutMinor:     b.PayoutMinor,
		ProfitMinor:     b.ProfitMinor,
		IsAutoCashout:   b.IsAutoCashout,
	}
}

func copyInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
