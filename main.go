package main

import (
	"container/heap"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"sync"
)

type Item struct {
	val int64
	url []byte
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
	readChanSize    = 5
	chunkLinesize   = 64 * 1024
	batchSizeParsed = 1000
)

var workerPool int = runtime.NumCPU()

type LineBuffer struct {
	Data []byte
}

func readBufferBytes(filePath string, chunkLines chan<- *LineBuffer, wg *sync.WaitGroup) {
	defer wg.Done()

	file, err := os.Open(filePath)
	if err != nil {
		fmt.Printf("Error opening file: %v\n", err)
		return
	}
	defer file.Close()

	buf := make([]byte, chunkLinesize)
	var remainder []byte

	for {
		n, err := file.Read(buf)
		if err != nil && err != io.EOF {
			fmt.Printf("Error reading file: %v\n", err)
			return
		}

		if n == 0 && err == io.EOF {
			break
		}

		data := append(remainder, buf[:n]...)

		lastNewline := -1

		for i := len(data) - 1; i >= 0; i-- {
			if data[i] == '\n' {
				lastNewline = i
				break
			}
		}

		if lastNewline == -1 {
			remainder = data
			continue
		}

		readChunk := make([]byte, lastNewline+1)
		copy(readChunk, data[:lastNewline+1])
		chunkLines <- &LineBuffer{Data: readChunk}

		remainder = make([]byte, len(data[lastNewline+1:]))
		copy(remainder, data[lastNewline+1:])

		if err == io.EOF {
			break
		}
	}

	if len(remainder) > 0 {
		remainderCopy := append([]byte(nil), remainder...)
		remainderCopy = append(remainderCopy, '\n')
		chunkLines <- &LineBuffer{Data: remainderCopy}
	}
}

func startWorkers(chunkLines <-chan *LineBuffer, parsedBatches chan<- []*Item, wg *sync.WaitGroup) {
	for i := 0; i < workerPool; i++ {
		wg.Add(1)

		go worker(chunkLines, parsedBatches, wg)
	}
}

func worker(chunkLines <-chan *LineBuffer, parsedBatches chan<- []*Item, wg *sync.WaitGroup) {
	defer wg.Done()
	workerParsedBatch := make([]*Item, 0, batchSizeParsed)

	for lineBuf := range chunkLines {
		data := lineBuf.Data

		start := 0

		for i := 0; i < len(data); i++ {
			if data[i] == '\n' {
				lineBytes := data[start:i]
				start = i + 1
				spaceIndex := -1

				for j := 0; j < len(lineBytes); j++ {
					if lineBytes[j] == ' ' {
						spaceIndex = j
						break
					}
				}

				if spaceIndex == -1 {
					fmt.Println("Warning: the line is incorrect")
					continue
				}

				urlBytes := lineBytes[:spaceIndex]
				valBytes := lineBytes[spaceIndex+1:]

				val, err := strconv.ParseInt(string(valBytes), 10, 64)
				if err != nil {
					fmt.Println("Warning: the value is not parsed to int")
					continue
				}

				url := make([]byte, len(urlBytes))
				copy(url, urlBytes)

				workerParsedBatch = append(workerParsedBatch, &Item{url: url, val: val})

				if len(workerParsedBatch) == batchSizeParsed {
					parsedBatches <- workerParsedBatch
					workerParsedBatch = make([]*Item, 0, batchSizeParsed)
				}
			}
		}
	}

	if len(workerParsedBatch) > 0 {
		parsedBatches <- workerParsedBatch
	}
}

func manageHeap(parsedBatches <-chan []*Item, pq *PriorityQueue, wg *sync.WaitGroup) {
	defer wg.Done()

	for batchOfItems := range parsedBatches {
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

	runtime.GOMAXPROCS(workerPool)
	filePath := os.Args[1]
	chunkLines := make(chan *LineBuffer, readChanSize)
	parsedBatches := make(chan []*Item)
	var wgReader sync.WaitGroup
	var wgWorkers sync.WaitGroup
	var wgHeap sync.WaitGroup

	wgReader.Add(1)

	go readBufferBytes(filePath, chunkLines, &wgReader)

	startWorkers(chunkLines, parsedBatches, &wgWorkers)

	go func() {
		wgReader.Wait()
		close(chunkLines)
	}()

	go func() {
		wgWorkers.Wait()
		close(parsedBatches)
	}()

	pq := make(PriorityQueue, 0)
	heap.Init(&pq)
	wgHeap.Add(1)

	go manageHeap(parsedBatches, &pq, &wgHeap)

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
		fmt.Println(string(results[i].url))
	}
}
