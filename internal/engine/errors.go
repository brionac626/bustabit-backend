package engine

import "fmt"

// Standard protocol error codes aligned with bustabit-hub/specs/ws-protocol.md.
const (
	CodeValidationError     = "VALIDATION_ERROR"
	CodeInsufficientBalance = "INSUFFICIENT_BALANCE"
	CodeBettingClosed       = "BETTING_CLOSED"
	CodeBetAlreadyExists    = "BET_ALREADY_EXISTS"
	CodeRoundAlreadyCrashed = "ROUND_ALREADY_CRASHED"
	CodeAlreadyCashedOut    = "ALREADY_CASHED_OUT"
	CodeBetNotFound         = "BET_NOT_FOUND"
	CodeChainExhausted      = "CHAIN_EXHAUSTED"
	CodeEngineStopped       = "ENGINE_STOPPED"
)

// EngineError is a typed domain rejection returned by the game engine.
type EngineError struct {
	Code    string
	Message string
	Cause   error
}

func (e *EngineError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %s (%v)", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *EngineError) Unwrap() error {
	return e.Cause
}

func newError(code, msg string, cause error) *EngineError {
	return &EngineError{Code: code, Message: msg, Cause: cause}
}
