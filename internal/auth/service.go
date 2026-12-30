package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

const (
	// DefaultWelcomeBalanceMinor grants $1,000.00 virtual demo credits to new players via ledger deposit.
	DefaultWelcomeBalanceMinor int64 = 100_000
	minUsernameRunes                 = 2
	maxUsernameRunes                 = 24
)

var (
	ErrUnauthorized    = errors.New("unauthorized: missing or invalid token")
	ErrInvalidUsername = errors.New("username must be 2 to 24 printable characters")
	ErrUsernameTaken   = sqlite.ErrUsernameTaken
)

// Store abstracts user persistence operations needed by Service.
type Store interface {
	CreateUserWithToken(ctx context.Context, user domain.User, tokenHash string, welcomeCreditMinor int64) (domain.User, error)
	GetUserByUsername(ctx context.Context, username string) (domain.User, error)
	GetUserByTokenHash(ctx context.Context, tokenHash string) (domain.User, error)
	UpdateUserTokenHash(ctx context.Context, userID, tokenHash string) error
}

// Service manages lightweight MVP guest sessions and username logins with SHA-256 hashed bearer tokens.
type Service struct {
	store               Store
	welcomeBalanceMinor int64
}

// New constructs an auth Service. If welcomeBalanceMinor <= 0, defaults to DefaultWelcomeBalanceMinor.
func New(store Store, welcomeBalanceMinor int64) *Service {
	if welcomeBalanceMinor < 0 {
		welcomeBalanceMinor = 0
	}
	return &Service{
		store:               store,
		welcomeBalanceMinor: welcomeBalanceMinor,
	}
}

// HashToken returns the lowercase SHA-256 hex digest of a raw bearer token.
func HashToken(rawToken string) string {
	sum := sha256.Sum256([]byte(rawToken))
	return hex.EncodeToString(sum[:])
}

func generateToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate token: %w", err)
	}
	return "bb_" + hex.EncodeToString(b[:]), nil
}

func generateGuestSuffix() (string, error) {
	var b [3]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate guest suffix: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

func validateUsername(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	n := utf8.RuneCountInString(name)
	if n < minUsernameRunes || n > maxUsernameRunes {
		return "", ErrInvalidUsername
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return "", ErrInvalidUsername
		}
	}
	return name, nil
}

// CreateGuest creates a new guest user session with an optional username and welcome balance.
func (s *Service) CreateGuest(ctx context.Context, optionalUsername string) (string, domain.User, error) {
	rawToken, err := generateToken()
	if err != nil {
		return "", domain.User{}, err
	}
	tokenHash := HashToken(rawToken)
	now := time.Now().UTC()

	if optionalUsername != "" {
		name, err := validateUsername(optionalUsername)
		if err != nil {
			return "", domain.User{}, err
		}
		user, err := s.store.CreateUserWithToken(ctx, domain.User{
			ID:        "usr_" + uuid.NewString(),
			Username:  name,
			IsGuest:   true,
			Currency:  domain.CurrencyUSD,
			CreatedAt: now,
			UpdatedAt: now,
		}, tokenHash, s.welcomeBalanceMinor)
		if err != nil {
			return "", domain.User{}, err
		}
		return rawToken, user, nil
	}

	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		suffix, err := generateGuestSuffix()
		if err != nil {
			return "", domain.User{}, err
		}
		user, err := s.store.CreateUserWithToken(ctx, domain.User{
			ID:        "usr_" + uuid.NewString(),
			Username:  "Guest_" + suffix,
			IsGuest:   true,
			Currency:  domain.CurrencyUSD,
			CreatedAt: now,
			UpdatedAt: now,
		}, tokenHash, s.welcomeBalanceMinor)
		if err == nil {
			return rawToken, user, nil
		}
		lastErr = err
		if !errors.Is(err, sqlite.ErrUsernameTaken) {
			return "", domain.User{}, err
		}
	}
	return "", domain.User{}, lastErr
}

// Login logs into an existing username (rotating its token and preserving balance) or creates a new player.
func (s *Service) Login(ctx context.Context, username string) (string, domain.User, error) {
	name, err := validateUsername(username)
	if err != nil {
		return "", domain.User{}, err
	}
	rawToken, err := generateToken()
	if err != nil {
		return "", domain.User{}, err
	}
	tokenHash := HashToken(rawToken)

	existing, err := s.store.GetUserByUsername(ctx, name)
	if err == nil {
		if err := s.store.UpdateUserTokenHash(ctx, existing.ID, tokenHash); err != nil {
			return "", domain.User{}, err
		}
		return rawToken, existing, nil
	}
	if !errors.Is(err, domain.ErrNotFound) {
		return "", domain.User{}, err
	}

	now := time.Now().UTC()
	created, err := s.store.CreateUserWithToken(ctx, domain.User{
		ID:        "usr_" + uuid.NewString(),
		Username:  name,
		IsGuest:   false,
		Currency:  domain.CurrencyUSD,
		CreatedAt: now,
		UpdatedAt: now,
	}, tokenHash, s.welcomeBalanceMinor)
	if err != nil {
		return "", domain.User{}, err
	}
	return rawToken, created, nil
}

// Authenticate validates a bearer token and returns the associated user.
func (s *Service) Authenticate(ctx context.Context, rawToken string) (domain.User, error) {
	clean := strings.TrimSpace(rawToken)
	if clean == "" {
		return domain.User{}, ErrUnauthorized
	}
	user, err := s.store.GetUserByTokenHash(ctx, HashToken(clean))
	if errors.Is(err, domain.ErrNotFound) {
		return domain.User{}, ErrUnauthorized
	}
	if err != nil {
		return domain.User{}, err
	}
	return user, nil
}
