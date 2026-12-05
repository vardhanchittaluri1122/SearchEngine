package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

const maxBodyBytes = 1 << 20

var cLanguagePattern = regexp.MustCompile(`(?i)\bc\+\+|\bc#|\bc\b`)

type server struct {
	crawlerURLs  map[string]string
	crawlerURL   string
	discoveryURL string
	embeddingURL string
	client       *http.Client
}

type domainCandidate struct {
	Domain          string  `json:"domain"`
	Captures        int64   `json:"captures"`
	DiscoverySource string  `json:"discovery_source,omitempty"`
	Category        string  `json:"category,omitempty"`
	ExampleURL      string  `json:"example_url,omitempty"`
	Similarity      float32 `json:"similarity,omitempty"`
}

type candidateURL struct {
	URL             string `json:"url"`
	Domain          string `json:"domain"`
	MatchScore      int    `json:"match_score,omitempty"`
	DiscoverySource string `json:"discovery_source,omitempty"`
}

type commonCrawlDiscovery struct {
	CrawlID       string            `json:"crawl_id"`
	Domains       []domainCandidate `json:"domains"`
	CandidateURLs []candidateURL    `json:"candidate_urls"`
	Method        string            `json:"method"`
}

type indexedURLEmbedding struct {
	URL       string    `json:"url"`
	Embedding []float64 `json:"embedding"`
}

func main() {
	sharedCrawlerURL := strings.TrimRight(env("CRAWLER_SERVICE_URL", ""), "/")
	legacyCrawlerURL := env("CRAWLER_SERVICE_URL", "http://localhost:8081/api/v1/search")
	crawlerURLs := map[string]string{
		"technology": env("CRAWLER_TECHNOLOGY_URL", legacyCrawlerURL),
		"health":     env("CRAWLER_HEALTH_URL", "http://localhost:8082/api/v1/search"),
	}
	discoveryURL := env("COMMONCRAWL_DISCOVERY_URL", "http://localhost:8000/internal/v1/commoncrawl/discover")
	embeddingURL := env("COMMONCRAWL_EMBED_URLS", "http://localhost:8000/internal/v1/commoncrawl/embed-urls")
	s := &server{crawlerURLs: crawlerURLs, crawlerURL: sharedCrawlerURL, discoveryURL: discoveryURL, embeddingURL: embeddingURL, client: &http.Client{Timeout: 30 * time.Minute}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("POST /api/v1/search", s.search)
	mux.HandleFunc("POST /api/v1/crawl", s.startExplicitCrawl)
	mux.HandleFunc("GET /api/v1/crawl-jobs/{job_id}", s.crawlJobStatus)
	mux.HandleFunc("POST /api/v1/pages/extract", s.extractPage)
	// Render provides PORT; retain :8080 for local development.
	addr := env("LISTEN_ADDR", ":"+env("PORT", "8080"))
	log.Printf("Go orchestrator listening on %s; shared crawler=%s; technology crawler=%s; health crawler=%s; discovery=%s; embedding=%s", addr, sharedCrawlerURL, crawlerURLs["technology"], crawlerURLs["health"], discoveryURL, embeddingURL)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

func (s *server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "healthy", "service": "go-orchestrator"})
}

// Return stored matches immediately. If there are no matches, expose candidate
// domains and enqueue a persistent Rust crawl job instead of waiting on CDX.
func (s *server) search(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxBodyBytes || !json.Valid(data) {
		writeError(w, http.StatusBadRequest, "Request must be valid JSON no larger than 1 MiB")
		return
	}
	var analysis map[string]any
	if err := json.Unmarshal(data, &analysis); err != nil {
		writeError(w, http.StatusBadRequest, "Request must be a JSON object")
		return
	}
	if analysis == nil {
		writeError(w, http.StatusBadRequest, "Request must be a JSON object")
		return
	}
	skipCommonCrawlDiscovery := boolValue(analysis["skip_common_crawl_discovery"])

	// The Python embedding classifier selects the sector and database. Go only
	// forwards that decision to the shared Rust service.
	queryText := stringValue(analysis["normalized_query"])
	if strings.TrimSpace(queryText) == "" {
		queryText = stringValue(analysis["original_query"])
	}
	keywords := preserveLanguageKeywords(analysis["keywords"], queryText)
	analysis["keywords"] = keywords
	sectorGroup := strings.ToLower(strings.TrimSpace(stringValue(analysis["sector_group"])))
	if sectorGroup == "" {
		sectorGroup = strings.ToLower(strings.TrimSpace(stringValue(analysis["sector"])))
	}
	databaseTarget := "technology"
	if sectorGroup == "health" {
		databaseTarget = "health"
	}
	analysis["database_target"] = databaseTarget
	analysis["sector_group"] = databaseTarget
	analysis["metadata_only"] = false
	analysis["defer_crawl"] = true
	if plan, ok := analysis["search_plan"].(map[string]any); ok {
		plan["source"] = databaseTarget
		plan["strategy"] = "database_then_common_crawl_url_metadata"
	}
	routedBody, err := json.Marshal(analysis)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Could not prepare routed query")
		return
	}
	responseAnalysis := routedBody
	crawlerURL := s.crawlerURLs[databaseTarget]
	if s.crawlerURL != "" {
		crawlerURL = s.crawlerURL
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	dbBody, status, err := s.postJSON(ctx, crawlerURL, routedBody)
	if err != nil {
		log.Printf("Rust database search failed: %v", err)
		writeError(w, http.StatusBadGateway, "Rust crawler/database service is unavailable")
		return
	}
	if status < 200 || status >= 300 {
		writeJSON(w, status, json.RawMessage(dbBody))
		return
	}
	var dbResult map[string]any
	if err := json.Unmarshal(dbBody, &dbResult); err != nil {
		writeError(w, http.StatusBadGateway, "Rust crawler returned invalid search JSON")
		return
	}
	for round := 0; round < 3 && boolValue(dbResult["needs_url_embeddings"]); round++ {
		urls := stringList(dbResult["url_embedding_candidates"])
		if len(urls) == 0 {
			writeError(w, http.StatusBadGateway, "Rust requested URL embeddings but returned no candidate URLs")
			return
		}
		payload, _ := json.Marshal(map[string]any{"urls": urls})
		embeddingBody, embeddingStatus, embeddingErr := s.postJSON(ctx, s.embeddingURL, payload)
		if embeddingErr != nil || embeddingStatus < 200 || embeddingStatus >= 300 {
			log.Printf("Candidate URL embedding failed: status=%d error=%v", embeddingStatus, embeddingErr)
			writeError(w, http.StatusBadGateway, "Python could not embed candidate URLs")
			return
		}
		var embedded struct {
			Embeddings []indexedURLEmbedding `json:"embeddings"`
		}
		if err := json.Unmarshal(embeddingBody, &embedded); err != nil || len(embedded.Embeddings) == 0 {
			writeError(w, http.StatusBadGateway, "Python returned invalid candidate URL embeddings")
			return
		}
		analysis["url_embeddings"] = embedded.Embeddings
		routedBody, err = json.Marshal(analysis)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "Could not prepare URL embedding request")
			return
		}
		dbBody, status, err = s.postJSON(ctx, crawlerURL, routedBody)
		if err != nil || status < 200 || status >= 300 {
			log.Printf("Rust URL-vector search failed: status=%d error=%v", status, err)
			writeError(w, http.StatusBadGateway, "Rust could not store or search candidate URL embeddings")
			return
		}
		if err := json.Unmarshal(dbBody, &dbResult); err != nil {
			writeError(w, http.StatusBadGateway, "Rust returned invalid search JSON after URL embedding")
			return
		}
	}
	if matchedCount(dbResult) > 0 || hasItems(dbResult["websites"]) {
		// Return stored results immediately. Query-time domain discovery and
		// page crawling are deliberately left for a separate follow-up action.
		s.respond(w, responseAnalysis, mustJSON(dbResult), nil)
		return
	}
	if hasSemanticCandidates(dbResult) && hasItems(dbResult["candidate_urls"]) {
		// Sector domain and URL metadata are already persisted in Postgres.
		// Do not launch another Common Crawl scan for every new query.
		dbResult["message"] = "No stored page content matched this query yet. Showing the sector’s indexed Common Crawl domains and URLs; page extraction is not started."
		discovery := map[string]any{
			"status":         "completed",
			"domains":        dbResult["candidate_domains"],
			"candidate_urls": dbResult["candidate_urls"],
			"method":         "postgres-sector-index",
			"message":        "Using the persistent Common Crawl index for this sector.",
		}
		s.respond(w, responseAnalysis, mustJSON(dbResult), discovery)
		return
	}
	if hasTrancoCandidates(dbResult) {
		// The Tranco list is a popularity-ranked domain catalog. Use hostname
		// matches as a fast fallback, then query Common Crawl only for those
		// domains instead of launching a broad Parquet scan for this search.
		candidates := parseDomainCandidates(dbResult["candidate_domains"])
		discovery := map[string]any{
			"status":         "completed",
			"domains":        candidates,
			"candidate_urls": []candidateURL{},
			"method":         "tranco-domain-catalog",
			"message":        "Candidate domains came from the Tranco popularity catalog. Rust is checking their Common Crawl URL captures in the background.",
		}
		dbResult["message"] = "No stored page matched yet. Tranco hostname candidates are shown while Rust checks their Common Crawl captures."
		if skipCommonCrawlDiscovery {
			discovery["message"] = "Using fast Tranco domain candidates. Common Crawl discovery is skipped for AI Answer."
			dbResult["message"] = "No saved page matched. Showing local domain candidates for live crawl."
			s.respond(w, responseAnalysis, mustJSON(dbResult), discovery)
			return
		}
		s.enqueueCrawl(w, ctx, crawlerURL, analysis, responseAnalysis, dbResult, candidates, nil, discovery)
		return
	}
	if registered, ok := dbResult["registered_domains"].([]any); ok && len(registered) > 0 {
		candidates := parseDomainCandidates(dbResult["candidate_domains"])
		if len(candidates) == 0 {
			for _, value := range registered {
				if domain, ok := value.(string); ok && strings.TrimSpace(domain) != "" {
					candidates = append(candidates, domainCandidate{Domain: domain, DiscoverySource: "postgres_registered_domain"})
				}
			}
		}
		if skipCommonCrawlDiscovery {
			discovery := map[string]any{
				"status":         "completed",
				"domains":        candidates,
				"candidate_urls": dbResult["candidate_urls"],
				"method":         "registered-domain-database",
				"message":        "Using locally registered domains. Common Crawl discovery is skipped for AI Answer.",
			}
			dbResult["message"] = "No saved page matched. Showing registered domains for live crawl."
			s.respond(w, responseAnalysis, mustJSON(dbResult), discovery)
			return
		}
		discovery, err := s.startDomainDiscovery(responseAnalysis)
		if err != nil {
			discovery = map[string]any{"status": "unavailable", "message": "Common Crawl discovery could not be queued."}
		} else {
			discovery["domains"] = candidates
			discovery["message"] = "Registered domains are shown. Common Crawl is discovering page URLs in the background; page crawling is not started."
		}
		dbResult["message"] = "No stored page matched yet. Domain discovery is running in the background."
		s.respond(w, responseAnalysis, mustJSON(dbResult), discovery)
		return
	}
	if skipCommonCrawlDiscovery {
		discovery := map[string]any{
			"status":         "skipped",
			"domains":        []domainCandidate{},
			"candidate_urls": []candidateURL{},
			"method":         "fast-database-search",
			"message":        "No local candidate domain was found; Common Crawl discovery was skipped for AI Answer.",
		}
		dbResult["message"] = "No saved page or local domain candidate matched this query."
		s.respond(w, responseAnalysis, mustJSON(dbResult), discovery)
		return
	}

	discovery, err := s.startDomainDiscovery(responseAnalysis)
	if err != nil {
		log.Printf("Could not queue Common Crawl discovery: %v", err)
		discovery = map[string]any{"status": "unavailable", "message": "Common Crawl discovery could not be queued."}
	} else {
		discovery["message"] = "This topic database has no matching pages yet. Common Crawl is discovering domains and URLs in the background. Page crawling is not started."
	}
	dbResult["message"] = "No stored page matched yet. Domain discovery is running in the background."
	s.respond(w, responseAnalysis, mustJSON(dbResult), discovery)
}

// startExplicitCrawl accepts a classified search plus user-supplied domains,
// then asks Rust to find matching archived pages and extract them in a job.
func (s *server) startExplicitCrawl(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxBodyBytes || !json.Valid(data) {
		writeError(w, http.StatusBadRequest, "Request must be valid JSON no larger than 1 MiB")
		return
	}
	var request map[string]any
	if err := json.Unmarshal(data, &request); err != nil || request == nil {
		writeError(w, http.StatusBadRequest, "Request must be a JSON object")
		return
	}
	values, ok := request["domains"].([]any)
	if !ok || len(values) == 0 || len(values) > 5 {
		writeError(w, http.StatusBadRequest, "Provide between 1 and 5 domains to crawl")
		return
	}
	domains := make([]string, 0, len(values))
	for _, raw := range values {
		domain, ok := raw.(string)
		if !ok || strings.TrimSpace(domain) == "" || len(domain) > 2048 {
			writeError(w, http.StatusBadRequest, "Each domain must be a non-empty hostname or URL")
			return
		}
		domains = append(domains, strings.TrimSpace(domain))
	}
	group := strings.ToLower(strings.TrimSpace(stringValue(request["sector_group"])))
	if group != "health" {
		group = "technology"
	}
	database := strings.TrimSpace(stringValue(request["database_name"]))
	if len(database) > 63 || !strings.HasPrefix(database, "searchengine_") || strings.Trim(database, "abcdefghijklmnopqrstuvwxyz0123456789_") != "" {
		writeError(w, http.StatusBadRequest, "database_name must be a lowercase searchengine_* name")
		return
	}
	delete(request, "domains")
	request["candidate_domains"] = domains
	request["sector_group"] = group
	request["metadata_only"] = false
	request["defer_crawl"] = false
	request["force_crawl"] = true
	request["pages_per_domain"] = 15
	request["live_crawl"] = true
	body, err := json.Marshal(request)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Could not prepare crawl request")
		return
	}
	crawlerURL := s.crawlerURL
	if crawlerURL == "" {
		crawlerURL = s.crawlerURLs[group]
	}
	endpoint := strings.TrimSuffix(crawlerURL, "/api/v1/search") + "/api/v1/crawl-jobs"
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	response, status, err := s.postJSON(ctx, endpoint, body)
	if err != nil {
		log.Printf("Could not queue explicit domain crawl: %v", err)
		writeError(w, http.StatusBadGateway, "Rust crawler could not queue this domain crawl")
		return
	}
	writeJSON(w, status, json.RawMessage(response))
}

func (s *server) startDomainDiscovery(analysis []byte) (map[string]any, error) {
	endpoint := strings.TrimSuffix(s.discoveryURL, "/discover") + "/discover/jobs"
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	body, status, err := s.postJSON(ctx, endpoint, analysis)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("Python discovery job endpoint returned HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	var job map[string]any
	if err := json.Unmarshal(body, &job); err != nil {
		return nil, fmt.Errorf("Python discovery job endpoint returned invalid JSON: %w", err)
	}
	return job, nil
}

func parseDomainCandidates(value any) []domainCandidate {
	data, err := json.Marshal(value)
	if err != nil || string(data) == "null" {
		return nil
	}
	var candidates []domainCandidate
	if json.Unmarshal(data, &candidates) != nil {
		return nil
	}
	return candidates
}

// Discover new candidate domains without delaying a response that already has
// stored URL matches. Rust runs the subsequent archive extraction as a job.
func (s *server) discoverAndQueueAdditional(analysisJSON []byte, currentResult map[string]any, crawlerURL string) {
	var analysis map[string]any
	if err := json.Unmarshal(analysisJSON, &analysis); err != nil {
		log.Printf("Could not prepare background Common Crawl discovery: %v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	body, status, err := s.postJSON(ctx, s.discoveryURL, analysisJSON)
	if err != nil || status < 200 || status >= 300 {
		log.Printf("Background Common Crawl discovery failed: status=%d error=%v", status, err)
		return
	}
	var discovery commonCrawlDiscovery
	if err := json.Unmarshal(body, &discovery); err != nil {
		log.Printf("Background Common Crawl discovery returned invalid JSON: %v", err)
		return
	}

	seen := make(map[string]bool)
	if websites, ok := currentResult["websites"].([]any); ok {
		for _, raw := range websites {
			if website, ok := raw.(map[string]any); ok {
				if domain := strings.ToLower(strings.TrimSpace(stringValue(website["domain"]))); domain != "" {
					seen[domain] = true
				}
			}
		}
	}
	candidates := make([]domainCandidate, 0, len(discovery.Domains))
	for _, candidate := range discovery.Domains {
		candidate.Domain = strings.ToLower(strings.TrimSpace(candidate.Domain))
		if candidate.Domain == "" || seen[candidate.Domain] {
			continue
		}
		seen[candidate.Domain] = true
		candidates = append(candidates, candidate)
		if len(candidates) == 5 {
			break
		}
	}
	if len(candidates) == 0 {
		log.Printf("Background Common Crawl discovery found no additional domains")
		return
	}
	candidateSet := make(map[string]bool, len(candidates))
	for _, candidate := range candidates {
		candidateSet[candidate.Domain] = true
	}
	newCandidateURLs := make([]candidateURL, 0, len(discovery.CandidateURLs))
	for _, candidateURL := range discovery.CandidateURLs {
		domain := strings.ToLower(strings.TrimSpace(candidateURL.Domain))
		if domain != "" && candidateSet[domain] {
			candidateURL.Domain = domain
			newCandidateURLs = append(newCandidateURLs, candidateURL)
		}
	}

	analysis["candidate_domains"] = candidates
	analysis["candidate_urls"] = newCandidateURLs
	analysis["metadata_only"] = false
	analysis["defer_crawl"] = false
	analysis["force_crawl"] = true
	if discovery.CrawlID != "" {
		analysis["index_collection"] = discovery.CrawlID
	}
	jobPayload, err := json.Marshal(analysis)
	if err != nil {
		log.Printf("Could not serialize background Common Crawl job: %v", err)
		return
	}
	jobURL := strings.TrimSuffix(crawlerURL, "/api/v1/search") + "/api/v1/crawl-jobs"
	jobBody, status, err := s.postJSON(ctx, jobURL, jobPayload)
	if err != nil || status < 200 || status >= 300 {
		log.Printf("Could not queue background Common Crawl crawl: status=%d error=%v", status, err)
		return
	}
	var job struct {
		JobID  int64  `json:"job_id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(jobBody, &job); err != nil || job.JobID <= 0 {
		log.Printf("Rust returned an invalid background Common Crawl job")
		return
	}
	log.Printf("Queued background Common Crawl job %d (%s) for %d additional domains", job.JobID, job.Status, len(candidates))
}

func (s *server) enqueueCrawl(w http.ResponseWriter, ctx context.Context, crawlerURL string, analysis map[string]any, responseAnalysis []byte, searchResult map[string]any, candidates []domainCandidate, candidateURLs []candidateURL, discovery any) {
	if len(candidates) == 0 {
		s.respond(w, responseAnalysis, mustJSON(searchResult), discovery)
		return
	}
	analysis["candidate_domains"] = candidates
	analysis["candidate_urls"] = candidateURLs
	analysis["metadata_only"] = false
	analysis["defer_crawl"] = false
	jobPayload, err := json.Marshal(analysis)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Could not prepare Common Crawl job")
		return
	}
	jobURL := strings.TrimSuffix(crawlerURL, "/api/v1/search") + "/api/v1/crawl-jobs"
	jobBody, status, err := s.postJSON(ctx, jobURL, jobPayload)
	if err != nil || status < 200 || status >= 300 {
		log.Printf("Could not queue Common Crawl crawl job: status=%d error=%v", status, err)
		searchResult["crawl_status"] = "unavailable"
		searchResult["message"] = "Candidate domains were found, but the background crawl could not be queued."
		s.respond(w, responseAnalysis, mustJSON(searchResult), discovery)
		return
	}
	var job struct {
		JobID  int64  `json:"job_id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(jobBody, &job); err != nil || job.JobID <= 0 {
		writeError(w, http.StatusBadGateway, "Rust returned an invalid crawl job")
		return
	}
	searchResult["candidate_domains"] = candidates
	searchResult["crawl_job_id"] = job.JobID
	searchResult["crawl_status"] = job.Status
	if hasTrancoCandidates(searchResult) {
		searchResult["message"] = "Popular domain candidates are shown now. Rust is checking their Common Crawl URL records in the background."
	} else {
		searchResult["message"] = "Candidate domains are shown now. Common Crawl is finding and storing matching page URLs in the background."
	}
	s.respond(w, responseAnalysis, mustJSON(searchResult), discovery)
}

func mustJSON(value any) []byte {
	data, _ := json.Marshal(value)
	return data
}

func (s *server) crawlJobStatus(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("job_id")
	if jobID == "" || strings.Trim(jobID, "0123456789") != "" {
		writeError(w, http.StatusBadRequest, "job_id must be numeric")
		return
	}
	query := r.URL.Query()
	base := s.crawlerURL
	if base == "" {
		group := query.Get("sector_group")
		if group != "health" {
			group = "technology"
		}
		base = strings.TrimSuffix(s.crawlerURLs[group], "/api/v1/search")
	} else {
		base = strings.TrimSuffix(base, "/api/v1/search")
	}
	values := url.Values{}
	values.Set("database_name", query.Get("database_name"))
	values.Set("sector_group", query.Get("sector_group"))
	endpoint := base + "/api/v1/crawl-jobs/" + jobID + "?" + values.Encode()
	request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, endpoint, nil)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Could not prepare crawl status request")
		return
	}
	response, err := s.client.Do(request)
	if err != nil {
		writeError(w, http.StatusBadGateway, "Rust crawl status service is unavailable")
		return
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil || len(body) >= 4<<20 || !json.Valid(body) {
		writeError(w, http.StatusBadGateway, "Rust returned invalid crawl status JSON")
		return
	}
	writeJSON(w, response.StatusCode, json.RawMessage(body))
}

func preserveLanguageKeywords(raw any, query string) []string {
	keywords := make([]string, 0, 24)
	if values, ok := raw.([]any); ok {
		for _, value := range values {
			if word, ok := value.(string); ok {
				word = strings.ToLower(strings.TrimSpace(word))
				if word != "" && !containsString(keywords, word) {
					keywords = append(keywords, word)
				}
			}
		}
	}
	for _, match := range cLanguagePattern.FindAllString(query, -1) {
		match = strings.ToLower(strings.TrimSpace(match))
		if match != "" && !containsString(keywords, match) {
			keywords = append(keywords, match)
		}
	}
	return keywords
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

// Page bodies are retrieved only when a caller explicitly requests extraction.
// The capture metadata must already exist in the selected sector database.
func (s *server) extractPage(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxBodyBytes || !json.Valid(data) {
		writeError(w, http.StatusBadRequest, "Request must be valid JSON no larger than 1 MiB")
		return
	}
	var request map[string]any
	if err := json.Unmarshal(data, &request); err != nil {
		writeError(w, http.StatusBadRequest, "Request must be a JSON object")
		return
	}
	if request == nil || strings.TrimSpace(stringValue(request["url"])) == "" {
		writeError(w, http.StatusBadRequest, "Request must include a URL")
		return
	}
	target := "technology"
	if strings.EqualFold(strings.TrimSpace(stringValue(request["sector"])), "health") {
		target = "health"
	}
	crawlerURL := s.crawlerURLs[target]
	if s.crawlerURL != "" {
		crawlerURL = s.crawlerURL
	}
	extractURL := strings.TrimSuffix(crawlerURL, "/api/v1/search") + "/api/v1/pages/extract-live"
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	body, status, err := s.postJSON(ctx, extractURL, data)
	if err != nil {
		log.Printf("Rust page extraction failed: %v", err)
		writeError(w, http.StatusBadGateway, "Rust page extraction service is unavailable")
		return
	}
	writeJSON(w, status, json.RawMessage(body))
}

func (s *server) postJSON(ctx context.Context, endpoint string, data []byte) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if len(body) >= 4<<20 || !json.Valid(body) {
		return nil, resp.StatusCode, io.ErrUnexpectedEOF
	}
	return body, resp.StatusCode, nil
}

func matchedCount(result map[string]any) int {
	value, ok := result["matched_count"].(float64)
	if !ok {
		return 0
	}
	return int(value)
}

func boolValue(value any) bool {
	flag, _ := value.(bool)
	return flag
}

func stringList(value any) []string {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok && strings.TrimSpace(text) != "" {
			result = append(result, text)
		}
	}
	return result
}

func hasSemanticCandidates(result map[string]any) bool {
	items, ok := result["candidate_domains"].([]any)
	if !ok {
		return false
	}
	for _, item := range items {
		candidate, ok := item.(map[string]any)
		if ok && candidate["discovery_source"] == "pgvector_domain_embedding" {
			return true
		}
	}
	return false
}

func hasTrancoCandidates(result map[string]any) bool {
	items, ok := result["candidate_domains"].([]any)
	if !ok {
		return false
	}
	for _, item := range items {
		candidate, ok := item.(map[string]any)
		if ok && strings.HasPrefix(strings.ToLower(stringValue(candidate["discovery_source"])), "tranco_popularity_rank_") {
			return true
		}
	}
	return false
}

func hasItems(value any) bool {
	items, ok := value.([]any)
	return ok && len(items) > 0
}

func stringValue(value any) string {
	text, _ := value.(string)
	return text
}

func (s *server) respond(w http.ResponseWriter, analysis, search []byte, discovery any) {
	result := map[string]any{"status": "success", "analysis": json.RawMessage(analysis), "search": json.RawMessage(search)}
	if discovery != nil {
		result["discovery"] = discovery
	}
	writeJSON(w, http.StatusOK, result)
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
