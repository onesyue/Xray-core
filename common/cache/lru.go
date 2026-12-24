package cache

import (
	"container/list"
	"sync"
)

// Lru simple, fast lru cache implementation
type Lru interface {
	Get(key interface{}) (value interface{}, ok bool)
	// Reverse lookups select the most recently written resident key for a value.
	GetKeyFromValue(value interface{}) (key interface{}, ok bool)
	PeekKeyFromValue(value interface{}) (key interface{}, ok bool) // Peek means check but NOT bring to top
	Put(key, value interface{})
}

type lru struct {
	capacity         int
	doubleLinkedlist *list.List
	keyToElement     map[any]*lruElement
	valueToElement   map[any]*lruElement
	mu               sync.Mutex
}

type lruElement struct {
	key   interface{}
	value interface{}
	node  *list.Element
	// Write order among keys with the same value is independent of LRU order.
	newer, older *lruElement
}

// NewLru initializes a lru cache
func NewLru(cap int) Lru {
	return &lru{
		capacity:         cap,
		doubleLinkedlist: list.New(),
		keyToElement:     make(map[any]*lruElement),
		valueToElement:   make(map[any]*lruElement),
	}
}

func (l *lru) Get(key interface{}) (value interface{}, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.keyToElement[key]; e != nil {
		l.doubleLinkedlist.MoveToFront(e.node)
		return e.value, true
	}
	return nil, false
}

func (l *lru) GetKeyFromValue(value interface{}) (key interface{}, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.valueToElement[value]; e != nil {
		l.doubleLinkedlist.MoveToFront(e.node)
		return e.key, true
	}
	return nil, false
}

func (l *lru) PeekKeyFromValue(value interface{}) (key interface{}, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.valueToElement[value]; e != nil {
		return e.key, true
	}
	return nil, false
}

func (l *lru) Put(key, value interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.keyToElement[key]
	if e != nil {
		l.unlinkValue(e)
		l.doubleLinkedlist.MoveToFront(e.node)
	} else {
		e = &lruElement{key: key}
		e.node = l.doubleLinkedlist.PushFront(e)
		l.keyToElement[key] = e
	}
	e.value = value
	e.older = l.valueToElement[value]
	if e.older != nil {
		e.older.newer = e
	}
	l.valueToElement[value] = e

	if l.doubleLinkedlist.Len() > l.capacity {
		old := l.doubleLinkedlist.Remove(l.doubleLinkedlist.Back()).(*lruElement)
		delete(l.keyToElement, old.key)
		l.unlinkValue(old)
	}
}

// unlinkValue removes just this key from the reverse index under l.mu.
func (l *lru) unlinkValue(e *lruElement) {
	if e.newer != nil {
		e.newer.older = e.older
	} else if e.older != nil {
		l.valueToElement[e.value] = e.older
	} else {
		delete(l.valueToElement, e.value)
	}
	if e.older != nil {
		e.older.newer = e.newer
	}
	e.newer, e.older = nil, nil
}
