package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"time"
)

type Job struct {
	id int
}

func produce(ctx context.Context, jobs chan<- Job) {
	defer close(jobs)
	for i := 1; ; i++ {
		select {
		case <-ctx.Done():
			fmt.Println("producer: stop")
			return
		case jobs <- Job{id: i}:
			fmt.Println("producer: sent", i)
			time.Sleep(500 * time.Millisecond)

		}
	}
}

func worker(ctx context.Context, id int, jobs <-chan Job, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			fmt.Printf("worker %d: cancel\n", id)
			return
		case job, ok := <-jobs:
			if !ok {
				fmt.Printf("worker %d: jobs closed\n", id)
				return
			}
			fmt.Printf("worker %d: job %d started\n", id, job.id)
			select {
			case <-time.After(800 * time.Millisecond):

				fmt.Printf("worker %d: job %d done\n", id, job.id)
			case <-ctx.Done():
				fmt.Printf("worker %d: interrupted\n", id)
				return
			}
		}
	}
}

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(), os.Interrupt,
	)
	defer stop()

	jobs := make(chan Job)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		produce(ctx, jobs)
	}()
	const workers = 3
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go worker(ctx, i, jobs, &wg)
	}
	fmt.Println("Запущено Нажми Ctrl+C...")
	<-ctx.Done()
	fmt.Println("\nСигнал пойман жду завершения...")

	wg.Wait()
	fmt.Println("Готово, все остановлено")
}
