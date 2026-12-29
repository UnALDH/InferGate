package scheduler

import (
	"container/list"
	"time"
)

type QueueItem struct {
	ReqID             string
	EnqueuedAt        time.Time
	VirtualDeadlineMs int64
	readyCh           chan struct{}
	dispatched        bool
	abortedErr        error
	listElem          *list.Element
	heapIndex         int
}

// WaitQueue abstracts the bounded waiting queue under Scheduler.mu.
type WaitQueue interface {
	Len() int
	Push(item *QueueItem)
	Pop() *QueueItem
	Remove(item *QueueItem) bool
}

// FIFOQueue provides O(1) push, pop, and arbitrary mid-queue removal via container/list.
type FIFOQueue struct {
	l *list.List
}

func NewFIFOQueue() *FIFOQueue {
	return &FIFOQueue{l: list.New()}
}

func (q *FIFOQueue) Len() int {
	return q.l.Len()
}

func (q *FIFOQueue) Push(item *QueueItem) {
	item.listElem = q.l.PushBack(item)
}

func (q *FIFOQueue) Pop() *QueueItem {
	front := q.l.Front()
	if front == nil {
		return nil
	}
	q.l.Remove(front)
	item := front.Value.(*QueueItem)
	item.listElem = nil
	return item
}

func (q *FIFOQueue) Remove(item *QueueItem) bool {
	if item.listElem == nil {
		return false
	}
	q.l.Remove(item.listElem)
	item.listElem = nil
	return true
}
