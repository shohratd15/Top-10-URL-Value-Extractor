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
	argsNum         = 2
	topN            = 10
	workerPool      = 4
	numSubStr       = 2
	countParts      = 2
	batchSizeLines  = 1000
	batchSizeParsed = 100
)

func readAndBatchLines(filePath string, lines chan<- []string, wg *sync.WaitGroup) {
	defer wg.Done()

	file, err := os.Open(filePath)
	if err != nil {
		fmt.Printf("Error opening file: %v\n", err)

		return
	}

	defer file.Close()

	sc := bufio.NewScanner(file)
	batch := make([]string, 0, batchSizeLines)

	for sc.Scan() {
		batch = append(batch, sc.Text())
		if len(batch) == batchSizeLines {
			lines <- batch
			batch = make([]string, 0, batchSizeLines)
		}
	}

	if len(batch) > 0 {
		lines <- batch
	}

	if err := sc.Err(); err != nil {
		fmt.Printf("Error reading file %v\n", err)
	}
}

func startWorkers(lines <-chan []string, parsedItems chan<- []*Item, wg *sync.WaitGroup) {
	for i := 0; i < workerPool; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			workedParsedBatch := make([]*Item, 0, batchSizeParsed)

			for batchOfLines := range lines {
				for _, line := range batchOfLines {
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

					workedParsedBatch = append(workedParsedBatch, &Item{val: val, url: url})

					if len(workedParsedBatch) == batchSizeParsed {
						parsedItems <- workedParsedBatch
						workedParsedBatch = make([]*Item, 0, batchSizeParsed)
					}
				}
			}

			if len(workedParsedBatch) > 0 {
				parsedItems <- workedParsedBatch
			}
		}()
	}
}

func manageHeap(parsedItems <-chan []*Item, pq *PriorityQueue, wg *sync.WaitGroup) {
	defer wg.Done()

	for batchOfItems := range parsedItems {
		for _, item := range batchOfItems {
			if pq.Len() < topN {
				heap.Push(pq, item)
			} else if item.val > (*pq)[0].val {
				heap.Pop(pq)
				heap.Push(pq, item)
			}
		}
	}
}

func main() {
	if len(os.Args) < argsNum {
		fmt.Println("Usage: go run main.go <filePath>")
		os.Exit(1)
	}

	filePath := os.Args[1]
	lines := make(chan []string)
	parsedItems := make(chan []*Item)
	var wgReader sync.WaitGroup
	var wgWorkers sync.WaitGroup
	var wgHeap sync.WaitGroup

	wgReader.Add(1)

	go readAndBatchLines(filePath, lines, &wgReader)

	startWorkers(lines, parsedItems, &wgWorkers)

	go func() {
		wgReader.Wait()
		close(lines)
	}()

	go func() {
		wgWorkers.Wait()
		close(parsedItems)
	}()

	pq := make(PriorityQueue, 0)
	heap.Init(&pq)
	wgHeap.Add(1)

	go manageHeap(parsedItems, &pq, &wgHeap)

	wgHeap.Wait()

	results := make([]*Item, 0, pq.Len())

	for pq.Len() > 0 {
		result, ok := heap.Pop(&pq).(*Item)
		if !ok {
			fmt.Println("Error: any could not be converted *Item")
			continue
		}

		results = append(results, result)
	}

	for i := len(results) - 1; i >= 0; i-- {
		fmt.Println(results[i].url)
	}
}
