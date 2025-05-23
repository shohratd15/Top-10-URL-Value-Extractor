package main

import (
	"bufio"
	"container/heap"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

type Item struct {
	val int
	url string
}

type PriorityQueue []*Item

func (pq PriorityQueue) Len() int { return len(pq) }

func (pq PriorityQueue) Less(i, j int) bool { return pq[i].val < pq[j].val }

func (pq PriorityQueue) Swap(i, j int) { pq[i], pq[j] = pq[j], pq[i] }

func (pq *PriorityQueue) Push(x any) {
	item, ok := x.(*Item)
	if !ok {
		fmt.Println("Error: any could not be converted *Item")
	}

	*pq = append(*pq, item)
}

func (pq *PriorityQueue) Pop() any {
	old := *pq
	n := len(old)
	item := old[n-1]
	*pq = old[0 : n-1]

	return item
}

const (
	argsNum    = 2
	topN       = 10
	workerPool = 4
)

func main() {
	if len(os.Args) < argsNum {
		fmt.Println("Usage: go run main.go <filePath>")
		os.Exit(1)
	}

	filePath := os.Args[1]
	lines := make(chan string)
	parsedItems := make(chan *Item)
	var wgWorkers sync.WaitGroup

	go func() {
		file, err := os.Open(filePath)
		if err != nil {
			fmt.Printf("Error opening file: %v\n", err)
			close(lines)

			return
		}

		defer file.Close()
		sc := bufio.NewScanner(file)

		for sc.Scan() {
			lines <- sc.Text()
		}

		if err := sc.Err(); err != nil {
			fmt.Printf("Error reading file %v\n", err)
		}

		close(lines)
	}()

	for i := 0; i < workerPool; i++ {
		wgWorkers.Add(1)

		go func() {
			defer wgWorkers.Done()

			for line := range lines {
				const (
					numSubStr  = 2
					countParts = 2
				)
				parts := strings.SplitN(line, " ", numSubStr)

				if len(parts) != countParts {
					fmt.Println("Warning: The line is not correct")
					continue
				}
				url := parts[0]

				val, err := strconv.Atoi(parts[1])
				if err != nil {
					fmt.Println("Warning: String could not be converted to number")
					continue
				}
				parsedItems <- &Item{val: val, url: url}
			}
		}()
	}

	go func() {
		wgWorkers.Wait()
		close(parsedItems)
	}()

	pq := make(PriorityQueue, 0)
	heap.Init(&pq)
	var wgHeap sync.WaitGroup
	wgHeap.Add(1)

	go func() {
		defer wgHeap.Done()

		for item := range parsedItems {
			if pq.Len() < topN {
				heap.Push(&pq, item)
			} else if item.val > pq[0].val {
				heap.Pop(&pq)
				heap.Push(&pq, item)
			}
		}
	}()

	wgHeap.Wait()

	results := make([]*Item, 0, pq.Len())

	for pq.Len() > 0 {
		result, ok := heap.Pop(&pq).(*Item)
		if !ok {
			fmt.Println("Error: any could not be converted *Item")
		}

		results = append(results, result)
	}

	for i := len(results) - 1; i >= 0; i-- {
		fmt.Println(results[i].url)
	}
}
