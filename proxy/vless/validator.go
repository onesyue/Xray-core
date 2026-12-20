package vless

import (
	"strings"
	"sync"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
)

type Validator interface {
	Get(id uuid.UUID) *protocol.MemoryUser
	Add(u *protocol.MemoryUser) error
	Del(email string) error
	GetByEmail(email string) *protocol.MemoryUser
	GetAll() []*protocol.MemoryUser
	GetCount() int64
}

func ProcessUUID(id [16]byte) [16]byte {
	id[6] = 0
	id[7] = 0
	return id
}

// ValidatorStats is a per-validator snapshot of rejected management operations.
// Authentication failures are counted separately by the request decoder.
type ValidatorStats struct {
	InvalidUsers    uint64
	DuplicateEmails uint64
	RejectedDeletes uint64
}

// MemoryValidator stores valid VLESS users. Its zero value is ready for use.
type MemoryValidator struct {
	// Both indexes must be published and removed together.
	mu    sync.RWMutex
	email map[string]*protocol.MemoryUser
	users map[[16]byte]*protocol.MemoryUser
	stats ValidatorStats
}

// Stats returns a copy without exposing user data or mutable counters.
func (v *MemoryValidator) Stats() ValidatorStats {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.stats
}

// Add a VLESS user, Email must be empty or unique.
func (v *MemoryValidator) Add(u *protocol.MemoryUser) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	var account *MemoryAccount
	if u != nil {
		account, _ = u.Account.(*MemoryAccount)
	}
	if account == nil || account.ID == nil {
		v.stats.InvalidUsers++
		return errors.New("无效的 VLESS 用户")
	}
	if v.users == nil {
		v.users = make(map[[16]byte]*protocol.MemoryUser)
		v.email = make(map[string]*protocol.MemoryUser)
	}
	if u.Email != "" {
		key := strings.ToLower(u.Email)
		if v.email[key] != nil {
			v.stats.DuplicateEmails++
			return errors.New("用户已存在")
		}
		v.email[key] = u
	}
	v.users[ProcessUUID(account.ID.UUID())] = u
	return nil
}

// Del a VLESS user with a non-empty Email.
func (v *MemoryValidator) Del(e string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if e == "" {
		v.stats.RejectedDeletes++
		return errors.New("邮箱不能为空")
	}
	key := strings.ToLower(e)
	u := v.email[key]
	if u == nil {
		v.stats.RejectedDeletes++
		return errors.New("用户不存在")
	}
	delete(v.email, key)
	id := ProcessUUID(u.Account.(*MemoryAccount).ID.UUID())
	// A later registration can share the same ID after route normalization.
	if v.users[id] == u {
		delete(v.users, id)
	}
	return nil
}

// Get a VLESS user with UUID, nil if user doesn't exist.
func (v *MemoryValidator) Get(id uuid.UUID) *protocol.MemoryUser {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.users[ProcessUUID(id)]
}

// Get a VLESS user with email, nil if user doesn't exist.
func (v *MemoryValidator) GetByEmail(email string) *protocol.MemoryUser {
	key := strings.ToLower(email)
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.email[key]
}

// GetAll returns named users.
func (v *MemoryValidator) GetAll() []*protocol.MemoryUser {
	v.mu.RLock()
	defer v.mu.RUnlock()
	users := make([]*protocol.MemoryUser, 0, len(v.email))
	for _, u := range v.email {
		users = append(users, u)
	}
	return users
}

// GetCount returns the number of named users.
func (v *MemoryValidator) GetCount() int64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return int64(len(v.email))
}
