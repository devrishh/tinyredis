package store

// Deque is a ring buffer giving O(1) push/pop at both ends, which is what LPUSH/RPOP queues need.
// (A plain slice makes LPUSH O(n) because every element shifts.)
type Deque struct {
	buf        [][]byte
	head, size int
}

func (d *Deque) Len() int { return d.size }

func (d *Deque) grow() {
	if d.size < len(d.buf) {
		return
	}
	n := len(d.buf) * 2
	if n == 0 {
		n = 8
	}
	nb := make([][]byte, n)
	for i := 0; i < d.size; i++ {
		nb[i] = d.buf[(d.head+i)%len(d.buf)]
	}
	d.buf, d.head = nb, 0
}

func (d *Deque) PushFront(v []byte) {
	d.grow()
	d.head = (d.head - 1 + len(d.buf)) % len(d.buf)
	d.buf[d.head] = v
	d.size++
}

func (d *Deque) PushBack(v []byte) {
	d.grow()
	d.buf[(d.head+d.size)%len(d.buf)] = v
	d.size++
}

func (d *Deque) PopFront() ([]byte, bool) {
	if d.size == 0 {
		return nil, false
	}
	v := d.buf[d.head]
	d.buf[d.head] = nil
	d.head = (d.head + 1) % len(d.buf)
	d.size--
	return v, true
}

func (d *Deque) PopBack() ([]byte, bool) {
	if d.size == 0 {
		return nil, false
	}
	i := (d.head + d.size - 1) % len(d.buf)
	v := d.buf[i]
	d.buf[i] = nil
	d.size--
	return v, true
}

func (d *Deque) At(i int) []byte { return d.buf[(d.head+i)%len(d.buf)] }

func (d *Deque) Slice() [][]byte {
	out := make([][]byte, d.size)
	for i := range out {
		out[i] = d.At(i)
	}
	return out
}
