package vless

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
)

func validatorUser(label string, id uuid.UUID) *protocol.MemoryUser {
	return &protocol.MemoryUser{Email: label, Account: &MemoryAccount{ID: protocol.NewID(id)}}
}

func TestValidatorDeleteKeepsReplacement(t *testing.T) {
	var v MemoryValidator
	id := uuid.UUID{1}
	other := id
	other[6], other[7] = 1, 2 // Only the route differs.
	first, second := validatorUser("First", id), validatorUser("Second", other)
	if v.Add(first) != nil || v.Add(second) != nil || v.Get(id) != second {
		t.Fatal("replacement failed")
	}
	if v.Del("FIRST") != nil || v.GetByEmail("first") != nil || v.Get(other) != second {
		t.Fatal("deleting an earlier registration removed the current one")
	}
	if v.Del("second") != nil || v.Get(id) != nil || v.GetCount() != 0 {
		t.Fatal("current registration was not removed")
	}
}

func TestValidatorInvalidAddIsAtomic(t *testing.T) {
	var v MemoryValidator
	for _, u := range []*protocol.MemoryUser{
		nil,
		{Email: "test"},
		{Email: "test", Account: (*MemoryAccount)(nil)},
		{Email: "test", Account: &MemoryAccount{}},
	} {
		if v.Add(u) == nil || v.GetCount() != 0 || v.GetByEmail("test") != nil {
			t.Fatal("invalid registration was published")
		}
	}
	if v.Del("") == nil || v.Stats() != (ValidatorStats{InvalidUsers: 4, RejectedDeletes: 1}) {
		t.Fatal("incorrect validation counters")
	}
	u := validatorUser("", uuid.UUID{1})
	if v.Add(u) != nil || v.Get(uuid.UUID{1}) != u || v.GetCount() != 0 || len(v.GetAll()) != 0 {
		t.Fatal("unnamed registration semantics changed")
	}
}

func TestValidatorConcurrentUpdates(t *testing.T) {
	var v MemoryValidator
	id := uuid.UUID{2}
	u := validatorUser("Test", id)
	const workers = 32
	var added, deleted atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range workers {
		wg.Go(func() {
			<-start
			if v.Add(u) == nil {
				added.Add(1)
			}
			v.Stats()
			v.GetAll()
			v.GetCount()
			v.GetByEmail("TEST")
			v.Get(id)
		})
	}
	close(start)
	wg.Wait()
	if added.Load() != 1 || v.GetCount() != 1 || v.GetByEmail("TEST") != u || v.Get(id) != u {
		t.Fatal("expected one consistent registration")
	}
	for range workers {
		wg.Go(func() {
			if v.Del("tEst") == nil {
				deleted.Add(1)
			}
			v.Stats()
			v.GetAll()
			v.Get(id)
		})
	}
	wg.Wait()
	if deleted.Load() != 1 || v.GetCount() != 0 || v.Get(id) != nil {
		t.Fatal("expected one consistent deletion")
	}
	if v.Stats() != (ValidatorStats{DuplicateEmails: workers - 1, RejectedDeletes: workers - 1}) {
		t.Fatal("lost updates or counted successful operations")
	}
	snapshot := v.Stats()
	snapshot.DuplicateEmails++
	if v.Stats() == snapshot || new(MemoryValidator).Stats() != (ValidatorStats{}) {
		t.Fatal("mutable or shared validator counters")
	}
}
