package features

import (
	"fmt"
	"reflect"
	"strings"
	"unsafe"

	feat "whatever/internal/domains/features"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
)

// column is one composed ID's results with their value type erased: what the graph holds.
type column interface {
	cell() any                               // the *feature.Cell[T] dependents bind to
	bind(b *feature.Binder, ring int) error  // the feature at b's coordinate, its node writing ring
	alloc()                                  // the buffer, one ring per shape; New calls it once
	bytes() int64                            // the buffer's size and its copies', from their sizes; allocates nothing
	buffer() any                             // the *frame.Buffer[T] consumers' views pin; nil until alloc
	pair() bool                              // whether its rings are pairs', not streams'
	pin(v frame.View[proto.Candle])          // view at v's frame; every read follows it
	fire(ring int, col int64) bool           // the node; writes Fresh and returns true, or Gap
	skip(ring int, col int64, s frame.State) // writes s, Gap or Ended, carrying the last Fresh value
	value() proto.ValueDescription           // its value type
}

// results is one composed ID's results: its buffer, its readers' view and the node of each ring.
type results[T any] struct {
	onPairs bool // a pair feature's
	newNode feature.Bind[T]
	shapes  []frame.Shape
	buf     *frame.Buffer[T]   // nil until alloc
	view    frame.View[T]      // re-pinned each frame; nodes hold its address from Bind
	nodes   []func() (T, bool) // by ring; nil where the ID does not run
	cellv   feature.Cell[T]    // what dependents bind to: &view, and copied's copies
}

/*
copied is a column whose history dependents read: results with a copy at each stream with a depth,
refilled when its node fires with a value. Columns without copies stay results, so their firing pays
nothing for them.
*/
type copied[T any] struct {
	*results[T]
	depths []int // by stream; 0 without a copy
}

/*
newColumn is the engine's switch: one case per supported value type. A struct value type adds a case,
importing its feature's domain package, as feat.Returns does. It returns a copied column when given
depths, by stream (copyDepths), and allocates no ring or copy, so any feature can be checked with it.
*/
func newColumn(f feature.Feature, shapes []frame.Shape, depths []int) (column, error) {
	switch bind := f.Bind.(type) {
	case feature.Bind[float64]:
		return newResults(f.Pair, bind, shapes, depths), nil
	case feature.Bind[int]:
		return newResults(f.Pair, bind, shapes, depths), nil
	case feature.Bind[feat.Returns]:
		return newResults(f.Pair, bind, shapes, depths), nil
	}
	return nil, fmt.Errorf("features: %s: unsupported Bind %T", f.ID, f.Bind)
}

func newResults[T any](pair bool, bind feature.Bind[T], shapes []frame.Shape, depths []int) column {
	r := &results[T]{
		onPairs: pair,
		newNode: bind,
		shapes:  shapes,
		nodes:   make([]func() (T, bool), len(shapes)),
	}
	r.cellv.View = &r.view
	if depths == nil {
		return r
	}
	r.cellv.Copies = make([]feature.Copy[T], len(depths)) // binders take their addresses
	return &copied[T]{results: r, depths: depths}
}

func (r *results[T]) cell() any { return &r.cellv }

func (r *results[T]) bind(b *feature.Binder, ring int) error {
	node := r.newNode(b)
	if err := b.Err(); err != nil {
		return err
	}
	r.nodes[ring] = node
	return nil
}

func (r *results[T]) alloc() { r.buf = frame.NewBuffer[T](r.shapes) }

func (r *results[T]) buffer() any { return r.buf }

func (r *results[T]) pair() bool { return r.onPairs }

func (r *results[T]) bytes() int64 {
	var slots int64
	for _, sh := range r.shapes {
		slots += sh.Slots
	}
	return slots * int64(unsafe.Sizeof(frame.Slot[T]{}))
}

func (r *results[T]) pin(v frame.View[proto.Candle]) { r.view = frame.Pin(v, r.buf) }

func (r *results[T]) fire(ring int, col int64) bool {
	v, ok := r.nodes[ring]()
	if !ok {
		r.skip(ring, col, frame.Gap)
		return false
	}
	r.buf.Ring(ring).Put(col, v, frame.Fresh)
	return true
}

func (r *results[T]) skip(ring int, col int64, s frame.State) {
	var zero T
	r.buf.Ring(ring).Put(col, zero, s)
}

/*
value describes a value type: float64 as float, int as int, and a struct as struct with its
fields' json names (jsonFields). Any other type is its kind's
name; newColumn admits none.
*/
func (r *results[T]) value() proto.ValueDescription {
	typeT := reflect.TypeFor[T]()

	switch typeT.Kind() {
	case reflect.Float64:
		return proto.ValueDescription{Kind: "float"}
	case reflect.Int:
		return proto.ValueDescription{Kind: "int"}
	case reflect.Struct:
		return proto.ValueDescription{Kind: "struct", Fields: jsonFields(typeT)}
	}

	return proto.ValueDescription{Kind: typeT.Kind().String()}
}

// jsonFields is a struct's fields as encoding/json names them, in field order: an untagged embedded
// struct's fields promoted in its place, "-" and unexported fields skipped.
func jsonFields(t reflect.Type) []string {
	var names []string
	for i := range t.NumField() {
		f := t.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		ft := f.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if f.Anonymous && name == "" && ft.Kind() == reflect.Struct {
			names = append(names, jsonFields(ft)...)
			continue
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		names = append(names, name)
	}
	return names
}

// alloc allocates the buffer, then each copy as deep as its stream's depth.
func (c *copied[T]) alloc() {
	c.results.alloc()
	for s, d := range c.depths {
		if d > 0 {
			c.cellv.Copies[s].Vals = make([]T, 0, d)
		}
	}
}

// bytes is the buffer's size and the copies'.
func (c *copied[T]) bytes() int64 {
	var vals int64
	for _, d := range c.depths {
		vals += int64(d)
	}
	var zero T
	return c.results.bytes() + vals*int64(unsafe.Sizeof(zero))
}

/*
fire runs the node as results does and, after a value, refills the ring's copy where it has one: the
ring's Data at the copy's depth and the column, before any dependent runs.
*/
func (c *copied[T]) fire(ring int, col int64) bool {
	if !c.results.fire(ring, col) {
		return false
	}
	if cp := &c.cellv.Copies[ring]; cap(cp.Vals) > 0 {
		cp.Vals, cp.Walked = c.buf.Ring(ring).Data(col, cap(cp.Vals), cp.Vals)
	}
	return true
}
