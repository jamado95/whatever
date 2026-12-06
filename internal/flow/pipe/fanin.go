package pipe

import "sync"

// FanIn combines multiple inputs into a single output.
// Output closes when all inputs close.
// No ordering guarantees - values emitted as they arrive.
func FanIn[T any](ins ...<-chan T) <-chan T {
	out := make(chan T)

	// track completion of all inputs
	var wg sync.WaitGroup
	wg.Add(len(ins))

	for _, in := range ins {
		go func(ch <-chan T) {
			defer wg.Done()
			for val := range ch {
				out <- val
			}
		}(in)
	}

	go func() {
		// wait for all inputs to close to close(out)
		wg.Wait()
		close(out)
	}()

	return out
}
