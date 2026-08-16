package priorityQueue

import (
	"math/rand/v2"
	"sort"
	"testing"
)

func TestSimple(t *testing.T) {
	type data struct {
		key   int
		value int
	}
	q := new(Queue[int, data])

	ts := make([]int, 100)
	for i := range ts {
		ts[i] = rand.Int()
	}
	for i := range ts {
		q.Enqueue(ts[i], data{i, ts[i]})
	}
	sort.Ints(ts)
	for i := range ts {
		qe := q.Dequeue()
		if qe == nil {
			t.Fatalf("short %d\n", i)
		}
		if int(qe.value) != ts[i] {
			t.Fatalf("order %d %d %d\n", i, qe.value, ts[i])
		}
	}
	if q.Dequeue() != nil {
		t.Fatal("long")
	}
}
