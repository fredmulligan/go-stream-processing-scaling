package main

import (
	"fmt"
	"hash/fnv"
	"math/rand"
	"sync"
	"time"
)


// PageView is what comes off the stream — a user hit a URL
type PageView struct {
	URL       string
	Timestamp time.Time
}

// Match is what we write back — this URL matched these campaigns
type Match struct {
	URL         string
	CampaignIDs []int
}

// simulateDBLookup pretends to be a Postgres query: SELECT campaign_ids FROM mappings WHERE url = ?
// Real latency would be ~5-50ms depending on load and indexes
func simulateDBLookup(url string) []int {
	time.Sleep(50 * time.Millisecond)

	// fake lookup table — in reality this is a big mapping table
	mappings := map[string][]int{
		"bbc.co.uk/sport":       {101, 204},
		"guardian.com/tech":     {101, 305},
		"nytimes.com/politics":  {204},
		"reddit.com/r/golang":   {305, 408},
		"ft.com/markets":        {408, 101},
		"techcrunch.com/ai":     {204, 305},
		"reuters.com/world":     {101},
		"bbc.co.uk/news":        {204, 408},
	}

	if ids, ok := mappings[url]; ok {
		return ids
	}
	return nil
}

// simulateDBWrite pretends to be: INSERT INTO matches (url, campaign_id, matched_at) VALUES ...
func simulateDBWrite(m Match) {
	time.Sleep(50 * time.Millisecond)
}
// simulateBatchDBLookup — one SELECT for all URLs at once
// SELECT campaign_ids FROM mappings WHERE url IN (?, ?, ?, ...)
func simulateBatchDBLookup(urls []string) map[string][]int {
	time.Sleep(60 * time.Millisecond) // one round trip, slightly bigger payload

	mappings := map[string][]int{
		"bbc.co.uk/sport":      {101, 204},
		"guardian.com/tech":    {101, 305},
		"nytimes.com/politics": {204},
		"reddit.com/r/golang":  {305, 408},
		"ft.com/markets":       {408, 101},
		"techcrunch.com/ai":    {204, 305},
		"reuters.com/world":    {101},
		"bbc.co.uk/news":       {204, 408},
	}

	results := make(map[string][]int)
	for _, url := range urls {
		if ids, ok := mappings[url]; ok {
			results[url] = ids
		}
	}
	return results
}

func simulateBatchDBWrite(matches []Match) {
	time.Sleep(60 * time.Millisecond)
}

// generateEvents makes a stream of fake page views
func generateEvents(n int) []PageView {
	urls := []string{
		"bbc.co.uk/sport",
		"guardian.com/tech",
		"nytimes.com/politics",
		"reddit.com/r/golang",
		"ft.com/markets",
		"techcrunch.com/ai",
		"reuters.com/world",
		"bbc.co.uk/news",
		"wikipedia.org/wiki/Cats",
		"stackoverflow.com/questions/12345",
		"youtube.com/watch?v=abc",
		"amazon.co.uk/dp/whatever",
	}


	events := make([]PageView, n)
	for i := range events {
		events[i] = PageView{
			URL:       urls[rand.Intn(len(urls))],
			Timestamp: time.Now(),
		}
	}
	return events
}

// processV1 — the slow way. One event at a time. Read, then write. Repeat.
func processV1(events []PageView) int {
	matched := 0
	for _, ev := range events {
		// 1. look up this URL in the database
		campaignIDs := simulateDBLookup(ev.URL)

		// 2. if it matched any campaigns, write those matches back
		if len(campaignIDs) > 0 {
			simulateDBWrite(Match{URL: ev.URL, CampaignIDs: campaignIDs})
			matched++
		}
	}
	return matched
}


// processV2 — batched. One read for all events, one write for all matches.
func processV2(events []PageView) int {
	// 1. collect all URLs
	urls := make([]string, len(events))
	for i, ev := range events {
		urls[i] = ev.URL
	}

	// 2. one batch lookup
	results := simulateBatchDBLookup(urls)

	// 3. build the matches
	var matches []Match
	for _, ev := range events {
		if ids, ok := results[ev.URL]; ok {
			matches = append(matches, Match{URL: ev.URL, CampaignIDs: ids})
		}
	}

	// 4. one batch write
	if len(matches) > 0 {
		simulateBatchDBWrite(matches)
	}

	return len(matches)
}

// processV3 — batched + cached. Only lookup URLs we haven't seen before.
func processV3(events []PageView, cache map[string][]int) int {
	// 1. split events into cached and uncached
	var uncachedURLs []string
	for _, ev := range events {
		if _, ok := cache[ev.URL]; !ok {
			uncachedURLs = append(uncachedURLs, ev.URL)
		}
	}

	// 2. batch lookup only the uncached URLs
	if len(uncachedURLs) > 0 {
		results := simulateBatchDBLookup(uncachedURLs)
		for url, ids := range results {
			cache[url] = ids
		}
		// also cache the misses — so we don't look them up again
		for _, url := range uncachedURLs {
			if _, ok := cache[url]; !ok {
				cache[url] = nil
			}
		}
	}

	// 3. build matches from cache
	var matches []Match
	for _, ev := range events {
		if ids := cache[ev.URL]; len(ids) > 0 {
			matches = append(matches, Match{URL: ev.URL, CampaignIDs: ids})
		}
	}

	// 4. batch write
	if len(matches) > 0 {
		simulateBatchDBWrite(matches)
	}

	return len(matches)
}

// partitionEvents splits events across workers by URL hash — same URL always goes to same worker
func partitionEvents(events []PageView, numWorkers int) [][]PageView {
	partitions := make([][]PageView, numWorkers)
	for _, ev := range events {
		h := fnv.New32a()
		h.Write([]byte(ev.URL))
		worker := int(h.Sum32()) % numWorkers
		partitions[worker] = append(partitions[worker], ev)
	}
	return partitions
}


// processV4 — horizontal scaling. Multiple workers, each with batching + caching.
func processV4(events []PageView, numWorkers int) int {
	partitions := partitionEvents(events, numWorkers)

	var wg sync.WaitGroup
	results := make([]int, numWorkers)

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cache := make(map[string][]int)
			results[workerID] = processV3(partitions[workerID], cache)
		}(i)
	}

	wg.Wait()

	total := 0
	for _, r := range results {
		total += r
	}
	return total
}



func main() {
	events := generateEvents(40)

	fmt.Println("=== Version 1: One at a time ===")
	fmt.Printf("Processing %d events...\n", len(events))
	start := time.Now()
	matched := processV1(events)
	elapsed := time.Since(start)
	fmt.Printf("Matched: %d\n", matched)
	fmt.Printf("Time: %s\n", elapsed)
	fmt.Printf("Throughput: %.1f events/sec\n", float64(len(events))/elapsed.Seconds())

	fmt.Println()

	fmt.Println("=== Version 2: Batched ===")
	fmt.Printf("Processing %d events...\n", len(events))
	start = time.Now()
	matched = processV2(events)
	elapsed = time.Since(start)
	fmt.Printf("Matched: %d\n", matched)
	fmt.Printf("Time: %s\n", elapsed)
	fmt.Printf("Throughput: %.1f events/sec\n", float64(len(events))/elapsed.Seconds())

	fmt.Println()

	cache := make(map[string][]int)

	fmt.Println("=== Version 3: Batched + Cached (cold) ===")
	fmt.Printf("Processing %d events...\n", len(events))
	start = time.Now()
	matched = processV3(events, cache)
	elapsed = time.Since(start)
	fmt.Printf("Matched: %d\n", matched)
	fmt.Printf("Time: %s\n", elapsed)
	fmt.Printf("Throughput: %.1f events/sec\n", float64(len(events))/elapsed.Seconds())
	fmt.Printf("Cache size: %d\n", len(cache))

	fmt.Println()

	events2 := generateEvents(40)

	fmt.Println("=== Version 3: Batched + Cached (warm) ===")
	fmt.Printf("Processing %d events...\n", len(events2))
	start = time.Now()
	matched = processV3(events2, cache)
	elapsed = time.Since(start)
	fmt.Printf("Matched: %d\n", matched)
	fmt.Printf("Time: %s\n", elapsed)
	fmt.Printf("Throughput: %.1f events/sec\n", float64(len(events2))/elapsed.Seconds())

	fmt.Println()

	events3 := generateEvents(400)

	fmt.Println("=== Version 4: Horizontal (4 workers) ===")
	fmt.Printf("Processing %d events...\n", len(events3))
	start = time.Now()
	matched = processV4(events3, 4)
	elapsed = time.Since(start)
	fmt.Printf("Matched: %d\n", matched)
	fmt.Printf("Time: %s\n", elapsed)
	fmt.Printf("Throughput: %.1f events/sec\n", float64(len(events3))/elapsed.Seconds())


}
