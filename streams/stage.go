package streams

// Event is a decoded record in flight through stages.
type Event[V any] struct {
	Key       []byte
	Value     V
	Time      int64 // event time, Unix milliseconds
	Topic     string
	Partition int32
	Offset    int64
}

// Stage transforms one event into zero or more events by calling emit.
type Stage[A, B any] func(e Event[A], emit func(Event[B])) error

// Filter keeps the events for which pred is true.
func Filter[V any](pred func(Event[V]) bool) Stage[V, V] {
	return func(e Event[V], emit func(Event[V])) error {
		if pred(e) {
			emit(e)
		}
		return nil
	}
}

// Map replaces the value, keeping key, time and origin.
func Map[A, B any](f func(Event[A]) (B, error)) Stage[A, B] {
	return func(e Event[A], emit func(Event[B])) error {
		v, err := f(e)
		if err != nil {
			return err
		}
		emit(Event[B]{Key: e.Key, Value: v, Time: e.Time, Topic: e.Topic, Partition: e.Partition, Offset: e.Offset})
		return nil
	}
}

// FlatMap replaces one event by several values with the same key and time.
func FlatMap[A, B any](f func(Event[A]) ([]B, error)) Stage[A, B] {
	return func(e Event[A], emit func(Event[B])) error {
		vs, err := f(e)
		if err != nil {
			return err
		}
		for _, v := range vs {
			emit(Event[B]{Key: e.Key, Value: v, Time: e.Time, Topic: e.Topic, Partition: e.Partition, Offset: e.Offset})
		}
		return nil
	}
}

// Rekey replaces the key.
func Rekey[V any](f func(Event[V]) []byte) Stage[V, V] {
	return func(e Event[V], emit func(Event[V])) error {
		e.Key = f(e)
		emit(e)
		return nil
	}
}

// Chain runs x and feeds each of its events to y. An error from either stops
// the event.
func Chain[A, B, C any](x Stage[A, B], y Stage[B, C]) Stage[A, C] {
	return func(e Event[A], emit func(Event[C])) error {
		var inner error
		err := x(e, func(b Event[B]) {
			if inner == nil {
				inner = y(b, emit)
			}
		})
		if err != nil {
			return err
		}
		return inner
	}
}
