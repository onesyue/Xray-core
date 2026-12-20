package strmatcher

import "testing"

func TestMphIndexCollisionStats(t *testing.T) {
	// Keep this test serial, as in TestMphMatcherGroupHashCollision.
	saved := mphMultipliers
	defer func() { mphMultipliers = saved }()
	mphMultipliers[0] = 1 // anagrams collide on the first attempt
	g := NewMphIndexMatcher()
	g.Add(FullMatcher("ab.com"))
	g.Add(DomainMatcher("ba.com"))
	g.Add(DomainMatcher("com"))
	stats, err := g.BuildWithStats()
	if err != nil || stats.HashCollisions != 1 || stats.SeedCollisions == 0 || !g.MatchAny("x.ba.com") {
		t.Fatalf("retry returned %+v, %v", stats, err)
	}

	for i := range mphMultipliers {
		mphMultipliers[i] = 1
	}
	g = NewMphIndexMatcher()
	g.Add(FullMatcher("ab"))
	g.Add(FullMatcher("ba"))
	if stats, err := g.BuildWithStats(); err != errMphCollision || stats.HashCollisions != len(mphMultipliers) {
		t.Fatalf("exhausted retries returned %+v, %v", stats, err)
	}
}
