package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Task struct {
	ID           string `json:"id"`
	Prompt       string `json:"prompt"`
	Response     string `json:"response,omitempty"`
	Status       string `json:"status"` // "pending", "approved", "rejected"
	UserFeedback string `json:"user_feedback,omitempty"`
}

type StatusResponse struct {
	Status   string `json:"status"`
	Message  string `json:"message"`
	DBReady  bool   `json:"db_ready"`
	HasGroq  bool   `json:"has_groq"`
	Model    string `json:"model"`
	Tasks    int    `json:"tasks_count"`
}

type GroqMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type GroqChatRequest struct {
	Model           string        `json:"model"`
	Messages        []GroqMessage `json:"messages"`
	Temperature     float64       `json:"temperature,omitempty"`
	ReasoningFormat string        `json:"reasoning_format,omitempty"`
}

type GroqChatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

const groqModel = "qwen/qwen3.8-27b"

var (
	db      *pgxpool.Pool
	tasksMu sync.Mutex
)

func initDB() error {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return fmt.Errorf("DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return err
	}

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS tasks (
			id TEXT PRIMARY KEY,
			prompt TEXT NOT NULL,
			response TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'pending',
			user_feedback TEXT NOT NULL DEFAULT ''
		)
	`)
	if err != nil {
		pool.Close()
		return err
	}

	db = pool
	return nil
}

func callGroqQwen(ctx context.Context, prompt string) (string, error) {
	apiKey := os.Getenv("GROQ_API_KEY")
	if apiKey == "" {
		return "", fmt.Errorf("GROQ_API_KEY is not set")
	}

	reqBody := GroqChatRequest{
		Model:           groqModel,
		ReasoningFormat: "hidden",
		Temperature:     0.7,
		Messages: []GroqMessage{
			{Role: "system", Content: "أنت مساعد هندسي دقيق وتجيب بوضوح واختصار."},
			{Role: "user", Content: prompt},
		},
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return "", err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.groq.com/openai/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("Authorization", "Bearer "+apiKey)
	httpReq.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 45 * time.Second}
	resp, err := client.Do(httpReq)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("groq error (%d): %s", resp.StatusCode, string(bodyBytes))
	}

	var out GroqChatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if len(out.Choices) == 0 {
		return "", fmt.Errorf("empty response from groq")
	}
	return out.Choices[0].Message.Content, nil
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	dbReady := false
	count := 0
	if db != nil && db.Ping(ctx) == nil {
		dbReady = true
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&count)
	}

	resp := StatusResponse{
		Status:  "healthy",
		Message: "Go HITL Backend with Supabase & Groq Ready!",
		DBReady: dbReady,
		HasGroq: os.Getenv("GROQ_API_KEY") != "",
		Model:   groqModel,
		Tasks:   count,
	}
	json.NewEncoder(w).Encode(resp)
}

func taskHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if r.Method == http.MethodPost {
		var t Task
		if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if t.ID == "" {
			http.Error(w, "id is required", http.StatusBadRequest)
			return
		}
		t.Status = "pending"

		_, err := db.Exec(ctx, `
			INSERT INTO tasks (id, prompt, response, status, user_feedback)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (id) DO UPDATE
			SET prompt = EXCLUDED.prompt, response = EXCLUDED.response, status = EXCLUDED.status, user_feedback = EXCLUDED.user_feedback
		`, t.ID, t.Prompt, t.Response, t.Status, t.UserFeedback)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(t)
		return
	}

	if r.Method == http.MethodGet {
		rows, err := db.Query(ctx, `SELECT id, prompt, response, status, user_feedback FROM tasks`)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		list := []Task{}
		for rows.Next() {
			var t Task
			if err := rows.Scan(&t.ID, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			list = append(list, t)
		}
		json.NewEncoder(w).Encode(list)
		return
	}

	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}

func generateTaskHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	var t Task
	if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if t.ID == "" || t.Prompt == "" {
		http.Error(w, "id and prompt are required", http.StatusBadRequest)
		return
	}

	genCtx, genCancel := context.WithTimeout(r.Context(), 50*time.Second)
	defer genCancel()

	aiReply, err := callGroqQwen(genCtx, t.Prompt)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	t.Response = aiReply
	t.Status = "pending"

	dbCtx, dbCancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer dbCancel()

	_, err = db.Exec(dbCtx, `
		INSERT INTO tasks (id, prompt, response, status, user_feedback)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (id) DO UPDATE
		SET prompt = EXCLUDED.prompt, response = EXCLUDED.response, status = EXCLUDED.status, user_feedback = EXCLUDED.user_feedback
	`, t.ID, t.Prompt, t.Response, t.Status, t.UserFeedback)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	json.NewEncoder(w).Encode(t)
}

func approveHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	var req struct {
		ID       string `json:"id"`
		Approved bool   `json:"approved"`
		Feedback string `json:"feedback"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	status := "rejected"
	if req.Approved {
		status = "approved"
	}

	tasksMu.Lock()
	defer tasksMu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	cmdTag, err := db.Exec(ctx, `
		UPDATE tasks SET status = $1, user_feedback = $2 WHERE id = $3
	`, status, req.Feedback, req.ID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if cmdTag.RowsAffected() == 0 {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	var updated Task
	err = db.QueryRow(ctx, `SELECT id, prompt, response, status, user_feedback FROM tasks WHERE id = $1`, req.ID).
		Scan(&updated.ID, &updated.Prompt, &updated.Response, &updated.Status, &updated.UserFeedback)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(updated)
}

func main() {
	if err := initDB(); err != nil {
		log.Printf("DB warning: %v", err)
	} else {
		defer db.Close()
	}

	http.HandleFunc("/status", statusHandler)
	http.HandleFunc("/tasks", taskHandler)
	http.HandleFunc("/tasks/generate", generateTaskHandler)
	http.HandleFunc("/tasks/approve", approveHandler)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}
	fmt.Printf("Starting Go HITL Server on port %s...\n", port)
	if err := http.ListenAndServe("0.0.0.0:"+port, nil); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
