package mapreduce

import (
	"bufio"
	"os"
	"regexp"
	"strings"
	"sync"
)

var splitter = regexp.MustCompile(`[^A-Za-z0-9_]+`)

func SplitFile(path string, chunkLines int) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	if chunkLines <= 0 {
		chunkLines = 200
	}

	scanner := bufio.NewScanner(file)
	chunks := make([]string, 0)
	lines := make([]string, 0, chunkLines)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
		if len(lines) == chunkLines {
			chunks = append(chunks, strings.Join(lines, "\n"))
			lines = lines[:0]
		}
	}
	if len(lines) > 0 {
		chunks = append(chunks, strings.Join(lines, "\n"))
	}
	return chunks, scanner.Err()
}

func CountWords(chunk string) map[string]int {
	lines := strings.Split(chunk, "\n")
	results := make(chan map[string]int, len(lines))
	var wg sync.WaitGroup

	for _, line := range lines {
		line := line
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make(map[string]int)
			for _, token := range splitter.Split(strings.ToLower(line), -1) {
				if token == "" {
					continue
				}
				local[token]++
			}
			results <- local
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	merged := make(map[string]int)
	for item := range results {
		for key, value := range item {
			merged[key] += value
		}
	}
	return merged
}
