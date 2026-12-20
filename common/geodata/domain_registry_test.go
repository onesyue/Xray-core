package geodata

import (
	"slices"
	"sync"
	"testing"
)

func TestDomainRegistryConcurrentReload(t *testing.T) {
	var reg DomainRegistry
	rules, err := ParseDomainRules([]string{"full:example.test", "domain:example.test"}, Domain_Substr)
	if err != nil {
		t.Fatal(err)
	}
	m, err := reg.BuildDomainMatcher(rules)
	if err != nil {
		t.Fatal(err)
	}
	// The caller retains both its messages and its slice after construction.
	rules[0].GetCustom().Value = "other.test"
	rules[1] = nil
	check := func() bool {
		got := m.Match("EXAMPLE.TEST.")
		slices.Sort(got)
		if !slices.Equal(got, []uint32{0, 1}) || !m.MatchAny("www.EXAMPLE.test.") || m.MatchAny("other.test") {
			t.Errorf("lookup changed during reload: %v", got)
			return false
		}
		got[0] = 42
		return true
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if !check() {
					return
				}
			}
		})
	}
	for range 4 {
		if err := reg.Reload(); err != nil {
			t.Error(err)
			break
		}
	}
	wg.Wait()
	check()
}

func TestDynamicDomainMatcherMissingReplacement(t *testing.T) {
	var d DynamicDomainMatcher
	if d.MatchAny("example.test") || len(d.Match("example.test")) != 0 {
		t.Fatal("uninitialized matcher returned a match")
	}
	m, err := newDomainMatcherFactory().BuildMatcher([]*DomainRule{
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Full, Value: "example.test"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	d.Reload(m)
	d.Reload(nil)
	d.Reload((*CompactMphDomainMatcher)(nil))
	if !d.MatchAny("EXAMPLE.TEST.") || !slices.Equal(d.Match("example.test"), []uint32{0}) {
		t.Fatal("missing replacement discarded the working matcher")
	}
}
