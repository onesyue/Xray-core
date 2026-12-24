package policy

import "reflect"

// LevelSnapshot is a detached copy of a level's session policy.
type LevelSnapshot struct {
	Level   uint32
	Session Session
}

// SnapshotLevel reads the level once and bounds the copy. A missing manager
// uses DefaultManager, including its level-specific timeout.
func SnapshotLevel(m Manager, level uint32) LevelSnapshot {
	if v := reflect.ValueOf(m); m == nil || v.Kind() == reflect.Pointer && v.IsNil() {
		m = DefaultManager{}
	}
	return LevelSnapshot{Level: level, Session: m.ForLevel(level).Bounded()}
}
