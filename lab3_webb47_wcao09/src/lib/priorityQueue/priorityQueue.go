package priorityQueue

import (
	"slices"

	"golang.org/x/exp/constraints"
)

type Queue[P constraints.Ordered, D any] []entry[P, D]

func (q Queue[P, D]) Head() (priority P, result D) {
	if len(q) == 0 {
		return
	} else {
		return q[0].priority, q[0].data
	}
}

func (q Queue[P, D]) Find(priority P) (result D, found bool) {
	for _, e := range q {
		if e.priority == priority {
			return e.data, true
		}
	}
	var empty D
	return empty, false
}

func (q Queue[P, D]) Replace(priority P, data D) {
	for i, e := range q {
		if e.priority == priority {
			q[i] = entry[P, D]{priority, data}
			return
		}
	}
	q.Enqueue(priority, data)
}

func (q *Queue[P, D]) Enqueue(priority P, data D) {
	insertBefore := len(*q)
	for i, e := range *q {
		if priority < e.priority {
			insertBefore = i
			break
		}
	}
	*q = slices.Insert(*q, insertBefore, entry[P, D]{priority, data})
}

func (q *Queue[P, D]) Dequeue() *D {
	if len(*q) == 0 {
		return nil
	}
	e := (*q)[0]
	*q = (*q)[1:]
	return &e.data
}

func (q *Queue[P, D]) IsEmpty() bool {
	return len(*q) == 0
}

func (q *Queue[P, D]) Length() int {
	return len(*q)
}

type entry[P constraints.Ordered, D any] struct {
	priority P
	data     D
}
