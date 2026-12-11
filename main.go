package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Task struct {
	ID           string `json:"id"`
	GoalID       string `json:"goal_id,omitempty"`
	StepOrder    int    `json:"step_order"`
	DependsOn    string `json:"depends_on,omitempty"`
	Attempts     int    `json:"attempts"`
	MaxAttempts  int    `json:"max_attempts"`
	Worker       string `json:"worker"`
	Validator    string `json:"validator,omitempty"`
	InputJSON    string `json:"input_json,omitempty"`
	Prompt       string `json:"prompt"`
	Response     string `json:"response,omitempty"`
	Status       string `json:"status"`
	UserFeedback string `json:"user_feedback,omitempty"`
}
type TaskEvent struct {
	ID        int64     `json:"id"`
	TaskID    string    `json:"task_id"`
	Attempt   int       `json:"attempt"`
	Worker    string    `json:"worker"`
	Status    string    `json:"status"`
	Response  string    `json:"response,omitempty"`
	Feedback  string    `json:"feedback,omitempty"`
	Error     string    `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}
type GoalCheckpoint struct {
	GoalID     string    `json:"goal_id"`
	GoalText   string    `json:"goal_text"`
	PlanJSON   string    `json:"plan_json"`
	Status     string    `json:"status"`
	LastTaskID string    `json:"last_task_id,omitempty"`
	LastStep   int       `json:"last_step"`
	UpdatedAt  time.Time `json:"updated_at"`
}
type Artifact struct {
	ID          int64     `json:"id"`
	GoalID      string    `json:"goal_id"`
	TaskID      string    `json:"task_id"`
	Name        string    `json:"name"`
	ContentType string    `json:"content_type"`
	Content     string    `json:"content"`
	Checksum    string    `json:"checksum"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}
type BinaryArtifact struct {
	Artifact
	DriveFileID     string     `json:"drive_file_id,omitempty"`
	DriveRevisionID string     `json:"drive_revision_id,omitempty"`
	DriveParentID   string     `json:"drive_parent_id,omitempty"`
	ByteSize        int64      `json:"byte_size"`
	MimeType        string     `json:"mime_type"`
	UploadStatus    string     `json:"upload_status"`
	DriveUpdatedAt  *time.Time `json:"drive_updated_at,omitempty"`
}
type serviceAccountCredentials struct {
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri"`
}
type driveClient struct {
	credentials serviceAccountCredentials
	folderID    string
}
type driveFile struct {
	ID           string    `json:"id"`
	HeadRevision string    `json:"headRevisionId"`
	Version      string    `json:"version"`
	UpdatedTime  time.Time `json:"updatedTime"`
}
type StatusResponse struct {
	Status  string   `json:"status"`
	Message string   `json:"message"`
	DBReady bool     `json:"db_ready"`
	HasGroq bool     `json:"has_groq"`
	Model   string   `json:"model"`
	Tasks   int      `json:"tasks_count"`
	Workers []string `json:"workers"`
}
type GroqMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}
type GroqChatRequest struct {
	Model           string        `json:"model"`
	Messages        []GroqMessage `json:"messages"`
	MaxTokens       int           `json:"max_tokens,omitempty"`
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
type PlannedStep struct {
	StepOrder   int    `json:"step_order"`
	Title       string `json:"title"`
	Prompt      string `json:"prompt"`
	Worker      string `json:"worker"`
	Validator   string `json:"validator"`
	MaxAttempts int    `json:"max_attempts"`
}

const groqModel = "qwen/qwen3.8-27b"

var (
	db      *pgxpool.Pool
	tasksMu sync.Mutex
)

var indexPage = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Goal Engine</title><style>
body{font-family:system-ui,sans-serif;max-width:980px;margin:24px auto;padding:0 14px;background:#0f172a;color:#f8fafc}.card{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:16px;margin-bottom:14px}input,textarea,select{width:100%;box-sizing:border-box;margin:6px 0 10px;padding:10px;border-radius:7px;border:1px solid #475569;background:#0f172a;color:#f8fafc}button{padding:9px 14px;border:0;border-radius:7px;cursor:pointer;font-weight:600;margin:4px 4px 0 0}.plan{background:#7c3aed;color:#fff}.gen{background:#2563eb;color:#fff}.ok{background:#16a34a;color:#fff}.no{background:#dc2626;color:#fff}.meta{font-size:13px;color:#94a3b8;margin-bottom:8px}pre{white-space:pre-wrap;background:#0f172a;padding:12px;border-radius:7px;line-height:1.55}.locked{opacity:.65}.notice{color:#fbbf24}.good{color:#86efac}.bad{color:#fca5a5}.tag{display:inline-block;padding:2px 7px;border-radius:10px;background:#334155;margin:2px}
</style></head><body><h2>Goal Engine + HITL</h2><p>Plan a goal, execute each worker, validate its output, and approve the result before dependent work continues.</p><div class="card"><h3>Plan a goal</h3><input id="goalId" placeholder="Goal ID, e.g. launch-app"><textarea id="goalText" rows="3" placeholder="Describe the desired outcome and constraints..."></textarea><button class="plan" onclick="planGoal()">Plan goal</button><span id="goalMsg"></span></div><div class="card"><h3>Standalone task</h3><input id="taskId" placeholder="Task ID"><textarea id="taskPrompt" rows="2" placeholder="Task prompt..."></textarea><select id="taskWorker"><option value="llm">LLM worker</option><option value="http_get">Read-only HTTP worker</option><option value="json_validate">JSON validator</option><option value="manual">Manual gate</option></select><button class="gen" onclick="generateTask()">Create and execute</button><span id="msg"></span></div><div id="tasksList"></div><script>
const $=id=>document.getElementById(id),esc=s=>String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');
async function api(path,opt){const r=await fetch(path,opt);let x;try{x=await r.json()}catch(_){x=await r.text()}if(!r.ok)throw Error(typeof x==='string'?x:(x.error||JSON.stringify(x)));return x}
async function loadTasks(){try{const data=await api('/tasks');$('tasksList').innerHTML='';data.forEach(t=>{const locked=t.status==='queued'||t.status==='running';const d=document.createElement('div');d.className='card '+(locked?'locked':'');let actions='';if(!locked){actions='<button class="gen" onclick="runTask(\''+esc(t.id)+'\')">Execute</button><button class="ok" onclick="decide(\''+esc(t.id)+'\',true)">Approve</button><button class="no" onclick="decide(\''+esc(t.id)+'\',false)">Reject / retry</button>'}else actions='<div class="notice">Waiting for dependency or execution.</div>';d.innerHTML='<div class="meta">ID <b>'+esc(t.id)+'</b> · goal <b>'+esc(t.goal_id||'standalone')+'</b> · step <b>'+t.step_order+'</b> · worker <span class="tag">'+esc(t.worker)+'</span> · status <b>'+esc(t.status)+'</b> · attempt '+t.attempts+'/'+t.max_attempts+' · dependency '+esc(t.depends_on||'none')+'</div><div><b>Task:</b> '+esc(t.prompt)+'</div><pre>'+(t.response?esc(t.response):'No output yet')+'</pre><input id="fb-'+esc(t.id)+'" placeholder="Human feedback..." value="'+esc(t.user_feedback||'')+'">'+actions;$('tasksList').appendChild(d)})}catch(e){$('tasksList').innerHTML='<div class="card bad">'+esc(e.message)+'</div>'}}
async function planGoal(){const goal_id=$('goalId').value.trim(),goal=$('goalText').value.trim();if(!goal_id||!goal){$('goalMsg').textContent=' Enter a goal ID and description.';return}$('goalMsg').textContent=' Planning...';try{await api('/goals/plan',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({goal_id,goal})});$('goalMsg').textContent=' Plan created.';$('goalText').value='';loadTasks()}catch(e){$('goalMsg').textContent=' '+e.message}}
async function generateTask(){const id=$('taskId').value.trim(),prompt=$('taskPrompt').value.trim(),worker=$('taskWorker').value;if(!id||!prompt){$('msg').textContent=' Enter an ID and prompt.';return}$('msg').textContent=' Executing...';try{await api('/tasks/generate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id,prompt,worker,step_order:1})});$('msg').textContent=' Done.';$('taskPrompt').value='';loadTasks()}catch(e){$('msg').textContent=' '+e.message}}
async function runTask(id){$('msg').textContent=' Executing...';try{await api('/tasks/generate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id})});$('msg').textContent=' Output ready for review.'}catch(e){$('msg').textContent=' '+e.message}loadTasks()}
async function decide(id,approved){const feedback=$('fb-'+id).value;$('msg').textContent=approved?' Approving...':' Retrying with feedback...';try{await api('/tasks/approve',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id,approved,feedback})});$('msg').textContent=approved?' Approved.':' New attempt ready.'}catch(e){$('msg').textContent=' '+e.message}loadTasks()}
loadTasks();setInterval(loadTasks,30000);</script></body></html>`

func initDB() error {
	url := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if url == "" {
		return errors.New("DATABASE_URL is not set")
	}
	ctx, c := context.WithTimeout(context.Background(), 20*time.Second)
	defer c()
	pool, e := pgxpool.New(ctx, url)
	if e != nil {
		return e
	}
	if e = pool.Ping(ctx); e != nil {
		pool.Close()
		return e
	}
	queries := []string{`CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,goal_id TEXT NOT NULL DEFAULT '',step_order INT NOT NULL DEFAULT 1,depends_on TEXT NOT NULL DEFAULT '',attempts INT NOT NULL DEFAULT 1,max_attempts INT NOT NULL DEFAULT 3,worker TEXT NOT NULL DEFAULT 'llm',validator TEXT NOT NULL DEFAULT '',input_json TEXT NOT NULL DEFAULT '',prompt TEXT NOT NULL,response TEXT NOT NULL DEFAULT '',status TEXT NOT NULL DEFAULT 'queued',user_feedback TEXT NOT NULL DEFAULT '')`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS depends_on TEXT NOT NULL DEFAULT ''`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS attempts INT NOT NULL DEFAULT 1`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS max_attempts INT NOT NULL DEFAULT 3`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS worker TEXT NOT NULL DEFAULT 'llm'`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS validator TEXT NOT NULL DEFAULT ''`, `ALTER TABLE tasks ADD COLUMN IF NOT EXISTS input_json TEXT NOT NULL DEFAULT ''`, `CREATE TABLE IF NOT EXISTS task_events(id BIGSERIAL PRIMARY KEY,task_id TEXT NOT NULL,attempt INT NOT NULL,worker TEXT NOT NULL DEFAULT 'llm',status TEXT NOT NULL,response TEXT NOT NULL DEFAULT '',feedback TEXT NOT NULL DEFAULT '',error TEXT NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`, `CREATE TABLE IF NOT EXISTS goal_checkpoints(goal_id TEXT PRIMARY KEY,goal_text TEXT NOT NULL DEFAULT '',plan_json TEXT NOT NULL DEFAULT '[]',status TEXT NOT NULL DEFAULT 'planned',last_task_id TEXT NOT NULL DEFAULT '',last_step INT NOT NULL DEFAULT 0,version BIGINT NOT NULL DEFAULT 1,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`, `CREATE TABLE IF NOT EXISTS engine_artifacts(id BIGSERIAL PRIMARY KEY,goal_id TEXT NOT NULL DEFAULT '',task_id TEXT NOT NULL DEFAULT '',name TEXT NOT NULL,content_type TEXT NOT NULL DEFAULT 'text/plain',content TEXT NOT NULL DEFAULT '',checksum TEXT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),UNIQUE(task_id,name))`, `ALTER TABLE engine_artifacts ADD COLUMN IF NOT EXISTS drive_file_id TEXT NOT NULL DEFAULT ''`, `ALTER TABLE engine_artifacts ADD COLUMN IF NOT EXISTS drive_revision_id TEXT NOT NULL DEFAULT ''`, `ALTER TABLE engine_artifacts ADD COLUMN IF NOT EXISTS drive_parent_id TEXT NOT NULL DEFAULT ''`, `ALTER TABLE engine_artifacts ADD COLUMN IF NOT EXISTS byte_size BIGINT NOT NULL DEFAULT 0`, `ALTER TABLE engine_artifacts ADD COLUMN IF NOT EXISTS mime_type TEXT NOT NULL DEFAULT ''`, `ALTER TABLE engine_artifacts ADD COLUMN IF NOT EXISTS upload_status TEXT NOT NULL DEFAULT ''`, `ALTER TABLE engine_artifacts ADD COLUMN IF NOT EXISTS drive_updated_at TIMESTAMPTZ`}
	for _, q := range queries {
		if _, e = pool.Exec(ctx, q); e != nil {
			pool.Close()
			return e
		}
	}
	db = pool
	rows, _ := db.Query(ctx, `SELECT id,attempt,worker,goal_id,step_order FROM tasks WHERE status='running'`)
	if rows != nil {
		defer rows.Close()
		for rows.Next() {
			var id, worker, goal string
			var attempt, step int
			if rows.Scan(&id, &attempt, &worker, &goal, &step) == nil {
				_, _ = db.Exec(ctx, `UPDATE tasks SET status='queued' WHERE id=$1`, id)
				_, _ = db.Exec(ctx, `INSERT INTO task_events(task_id,attempt,worker,status,error) VALUES($1,$2,$3,'recovered','process restarted before completion')`, id, attempt, worker)
				_, _ = db.Exec(ctx, `UPDATE goal_checkpoints SET status='resumable',last_task_id=$1,last_step=$2,updated_at=NOW(),version=version+1 WHERE goal_id=$3`, id, step, goal)
			}
		}
	}
	return nil
}
func workers() []string {
	return []string{"llm", "http_get", "json_validate", "manual", "artifact_save"}
}
func truncate(s string, n int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= n {
		return string(r)
	}
	return string(r[:n]) + "..."
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(v)
}
func newDriveClient() (*driveClient, error) {
	raw, folder := strings.TrimSpace(os.Getenv("GOOGLE_SERVICE_ACCOUNT_JSON")), strings.TrimSpace(os.Getenv("GOOGLE_DRIVE_FOLDER_ID"))
	if raw == "" || folder == "" {
		return nil, errors.New("Google Drive credentials are not configured")
	}
	var credentials serviceAccountCredentials
	if json.Unmarshal([]byte(raw), &credentials) != nil || credentials.ClientEmail == "" || credentials.PrivateKey == "" {
		return nil, errors.New("GOOGLE_SERVICE_ACCOUNT_JSON is invalid")
	}
	if credentials.TokenURI == "" {
		credentials.TokenURI = "https://oauth2.googleapis.com/token"
	}
	return &driveClient{credentials: credentials, folderID: folder}, nil
}
func (d *driveClient) accessToken(ctx context.Context) (string, error) {
	block, _ := pem.Decode([]byte(d.credentials.PrivateKey))
	if block == nil {
		return "", errors.New("service account private key is not PEM")
	}
	key, e := x509.ParsePKCS8PrivateKey(block.Bytes)
	if e != nil {
		var pk *rsa.PrivateKey
		pk, e = x509.ParsePKCS1PrivateKey(block.Bytes)
		key = pk
	}
	rsaKey, ok := key.(*rsa.PrivateKey)
	if e != nil || !ok {
		return "", errors.New("service account private key is not RSA")
	}
	now := time.Now()
	header, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	claims, _ := json.Marshal(map[string]any{"iss": d.credentials.ClientEmail, "scope": "https://www.googleapis.com/auth/drive", "aud": d.credentials.TokenURI, "iat": now.Unix(), "exp": now.Add(time.Hour).Unix()})
	unsigned := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(claims)
	signature, e := rsa.SignPKCS1v15(nil, rsaKey, crypto.SHA256, sha256Bytes([]byte(unsigned)))
	if e != nil {
		return "", e
	}
	assertion := unsigned + "." + base64.RawURLEncoding.EncodeToString(signature)
	form := url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"}, "assertion": {assertion}}
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, d.credentials.TokenURI, strings.NewReader(form.Encode()))
	if e != nil {
		return "", e
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, e := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if e != nil {
		return "", e
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))
		return "", fmt.Errorf("Google token request failed (%d): %s", resp.StatusCode, truncate(string(body), 500))
	}
	var token struct {
		AccessToken string `json:"access_token"`
	}
	if e = json.NewDecoder(resp.Body).Decode(&token); e != nil || token.AccessToken == "" {
		return "", errors.New("Google token response did not include access_token")
	}
	return token.AccessToken, nil
}

func sha256Bytes(b []byte) []byte { sum := sha256.Sum256(b); return sum[:] }

func (d *driveClient) upload(ctx context.Context, name, contentType string, content []byte) (driveFile, error) {
	token, e := d.accessToken(ctx)
	if e != nil {
		return driveFile{}, e
	}
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	metadata := map[string]any{"name": name, "mimeType": contentType, "parents": []string{d.folderID}}
	part, e := writer.CreatePart(map[string][]string{"Content-Type": {"application/json; charset=UTF-8"}})
	if e != nil {
		return driveFile{}, e
	}
	metadataBytes, _ := json.Marshal(metadata)
	if _, e = part.Write(metadataBytes); e != nil {
		return driveFile{}, e
	}
	part, e = writer.CreatePart(map[string][]string{"Content-Type": {contentType}})
	if e != nil {
		return driveFile{}, e
	}
	if _, e = part.Write(content); e != nil {
		return driveFile{}, e
	}
	if e = writer.Close(); e != nil {
		return driveFile{}, e
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,headRevisionId,version,updatedTime", &body)
	if e != nil {
		return driveFile{}, e
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	resp, e := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if e != nil {
		return driveFile{}, e
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))
		return driveFile{}, fmt.Errorf("Google Drive upload failed (%d): %s", resp.StatusCode, truncate(string(errBody), 500))
	}
	var file driveFile
	if e = json.NewDecoder(resp.Body).Decode(&file); e != nil || file.ID == "" {
		return driveFile{}, errors.New("Google Drive upload returned no file ID")
	}
	return file, nil
}
func (d *driveClient) download(ctx context.Context, fileID string) (*http.Response, error) {
	token, e := d.accessToken(ctx)
	if e != nil {
		return nil, e
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.googleapis.com/drive/v3/files/"+url.PathEscape(fileID)+"?alt=media", nil)
	if e != nil {
		return nil, e
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, e := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if e != nil {
		return nil, e
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 500))
		return nil, fmt.Errorf("Google Drive download failed (%d): %s", resp.StatusCode, truncate(string(body), 300))
	}
	return resp, nil
}
func callGroq(ctx context.Context, system, user string, max int) (string, error) {
	key := os.Getenv("GROQ_API_KEY")
	if key == "" {
		return "", errors.New("GROQ_API_KEY is not set")
	}
	if max < 1 || max > 1200 {
		max = 700
	}
	b, _ := json.Marshal(GroqChatRequest{Model: groqModel, MaxTokens: max, Temperature: .25, ReasoningFormat: "hidden", Messages: []GroqMessage{{Role: "system", Content: system}, {Role: "user", Content: user}}})
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.groq.com/openai/v1/chat/completions", bytes.NewReader(b))
	if e != nil {
		return "", e
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, e := (&http.Client{Timeout: 90 * time.Second}).Do(req)
	if e != nil {
		return "", e
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		x, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("groq error (%d): %s", resp.StatusCode, truncate(string(x), 500))
	}
	var out GroqChatResponse
	if e = json.NewDecoder(resp.Body).Decode(&out); e != nil {
		return "", e
	}
	if len(out.Choices) == 0 {
		return "", errors.New("empty model response")
	}
	return strings.TrimSpace(out.Choices[0].Message.Content), nil
}
func jsonArray(s string) string {
	s = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(s, "```json"), "```"))
	a, b := strings.Index(s, "["), strings.LastIndex(s, "]")
	if a >= 0 && b > a {
		return s[a : b+1]
	}
	return s
}
func buildContext(ctx context.Context, goal string, step int) string {
	if goal == "" {
		return ""
	}
	rows, e := db.Query(ctx, `SELECT step_order,response FROM tasks WHERE goal_id=$1 AND step_order<$2 AND status='approved' AND response<>'' ORDER BY step_order ASC`, goal, step)
	if e != nil {
		return ""
	}
	defer rows.Close()
	var p []string
	for rows.Next() {
		var n int
		var r string
		if rows.Scan(&n, &r) == nil {
			p = append(p, fmt.Sprintf("Step %d:\n%s", n, truncate(r, 1800)))
		}
	}
	return strings.Join(p, "\n\n")
}
func homeHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(indexPage))
}
func statusHandler(w http.ResponseWriter, r *http.Request) {
	ctx, c := context.WithTimeout(r.Context(), 5*time.Second)
	defer c()
	ready := db != nil && db.Ping(ctx) == nil
	count := 0
	if ready {
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&count)
	}
	writeJSON(w, StatusResponse{Status: "healthy", Message: "Extensible Goal Engine with HITL", DBReady: ready, HasGroq: os.Getenv("GROQ_API_KEY") != "", Model: groqModel, Tasks: count, Workers: workers()})
}
func workerHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", 405)
		return
	}
	writeJSON(w, map[string]any{"workers": workers(), "contracts": map[string]string{"llm": "model-generated output", "http_get": "read-only URL from input_json.url", "json_validate": "deterministic required-key validation", "manual": "human-only gate"}})
}
func taskHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	rows, e := db.Query(ctx, `SELECT id,goal_id,step_order,depends_on,attempts,max_attempts,worker,validator,input_json,prompt,response,status,user_feedback FROM tasks ORDER BY goal_id ASC,step_order ASC,id ASC`)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		var t Task
		if e = rows.Scan(&t.ID, &t.GoalID, &t.StepOrder, &t.DependsOn, &t.Attempts, &t.MaxAttempts, &t.Worker, &t.Validator, &t.InputJSON, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback); e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		out = append(out, t)
	}
	writeJSON(w, out)
}
func loadTask(ctx context.Context, id string) (Task, error) {
	var t Task
	e := db.QueryRow(ctx, `SELECT id,goal_id,step_order,depends_on,attempts,max_attempts,worker,validator,input_json,prompt,response,status,user_feedback FROM tasks WHERE id=$1`, id).Scan(&t.ID, &t.GoalID, &t.StepOrder, &t.DependsOn, &t.Attempts, &t.MaxAttempts, &t.Worker, &t.Validator, &t.InputJSON, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback)
	return t, e
}

func planGoalHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	var req struct {
		GoalID string `json:"goal_id"`
		Goal   string `json:"goal"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || strings.TrimSpace(req.GoalID) == "" || strings.TrimSpace(req.Goal) == "" {
		http.Error(w, "goal_id and goal are required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 95*time.Second)
	defer c()
	raw, e := callGroq(ctx, "You are a workflow compiler. Return ONLY JSON array. Split the goal into 3-6 sequential executable steps. Each object must have step_order,title,prompt,worker,validator,max_attempts. worker must be one of llm,http_get,json_validate,manual. Use manual for irreversible or approval-only actions. Use validators only as simple required_keys JSON validation or empty string.", "Goal:\n"+truncate(req.Goal, 2000), 700)
	if e != nil {
		http.Error(w, e.Error(), 502)
		return
	}
	var steps []PlannedStep
	if json.Unmarshal([]byte(jsonArray(raw)), &steps) != nil || len(steps) == 0 {
		steps = []PlannedStep{{1, "Define success criteria", "Define requirements and measurable success criteria", "llm", "", 3}, {2, "Produce the deliverable", "Create the requested deliverable using the approved requirements", "llm", "", 3}, {3, "Review", "Review the deliverable for correctness and risks", "manual", "", 1}}
	}
	sort.SliceStable(steps, func(i, j int) bool { return steps[i].StepOrder < steps[j].StepOrder })
	if len(steps) > 6 {
		steps = steps[:6]
	}
	tx, e := db.Begin(ctx)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer tx.Rollback(ctx)
	out := []Task{}
	for i, s := range steps {
		id := fmt.Sprintf("%s-step-%d", req.GoalID, i+1)
		dep := ""
		if i > 0 {
			dep = fmt.Sprintf("%s-step-%d", req.GoalID, i)
		}
		worker := s.Worker
		if worker != "llm" && worker != "http_get" && worker != "json_validate" && worker != "manual" {
			worker = "llm"
		}
		attempts := s.MaxAttempts
		if attempts < 1 || attempts > 5 {
			attempts = 3
		}
		prompt := strings.TrimSpace(s.Prompt)
		if prompt == "" {
			prompt = strings.TrimSpace(s.Title)
		}
		if strings.HasPrefix(strings.TrimSpace(s.Validator), "required_keys:") && worker == "llm" {
			prompt += "\nReturn only a valid JSON object containing the required keys from the validator."
		}
		_, e = tx.Exec(ctx, `INSERT INTO tasks(id,goal_id,step_order,depends_on,attempts,max_attempts,worker,validator,input_json,prompt,response,status,user_feedback) VALUES($1,$2,$3,$4,1,$5,$6,$7,'',$8,'','queued','') ON CONFLICT(id) DO UPDATE SET goal_id=EXCLUDED.goal_id,step_order=EXCLUDED.step_order,depends_on=EXCLUDED.depends_on,attempts=1,max_attempts=EXCLUDED.max_attempts,worker=EXCLUDED.worker,validator=EXCLUDED.validator,prompt=EXCLUDED.prompt,input_json='',response='',status='queued',user_feedback=''`, id, req.GoalID, i+1, dep, attempts, worker, strings.TrimSpace(s.Validator), prompt)
		if e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		out = append(out, Task{ID: id, GoalID: req.GoalID, StepOrder: i + 1, DependsOn: dep, Attempts: 1, MaxAttempts: attempts, Worker: worker, Validator: s.Validator, Prompt: prompt, Status: "queued"})
	}
	if e = tx.Commit(ctx); e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	planBytes, _ := json.Marshal(steps)
	saveCheckpoint(ctx, req.GoalID, req.Goal, string(planBytes), "planned", "", 0)
	writeJSON(w, out)
}

func requiredKeys(validator string) []string {
	keys := strings.TrimSpace(strings.TrimPrefix(validator, "required_keys:"))
	if keys == "" {
		return nil
	}
	var parsed []string
	if json.Unmarshal([]byte(keys), &parsed) == nil {
		return parsed
	}
	keys = strings.Trim(keys, "[]")
	parts := strings.Split(keys, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.Trim(strings.TrimSpace(part), "\\\"'")
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func validateOutput(worker, validator, output string, input string) error {
	if strings.TrimSpace(output) == "" {
		return errors.New("worker returned empty output")
	}
	if validator == "" {
		return nil
	}
	if worker == "json_validate" || strings.HasPrefix(validator, "required_keys:") {
		var v any
		if json.Unmarshal([]byte(output), &v) != nil {
			return errors.New("output is not valid JSON")
		}
		keys := requiredKeys(validator)
		if len(keys) == 0 {
			return nil
		}
		obj, ok := v.(map[string]any)
		if !ok {
			return errors.New("output must be a JSON object")
		}
		for _, k := range keys {
			if _, ok := obj[k]; !ok {
				return fmt.Errorf("missing required key: %s", k)
			}
		}
	}
	return nil
}
func runWorker(ctx context.Context, t Task, feedback string) (string, error) {
	switch t.Worker {
	case "artifact_save":
		if strings.TrimSpace(t.InputJSON) == "" {
			return "", errors.New("artifact_save requires input_json")
		}
		return t.InputJSON, nil
	case "manual":
		return "", errors.New("manual worker requires human input")
	case "http_get":
		var in struct {
			URL string `json:"url"`
		}
		if json.Unmarshal([]byte(t.InputJSON), &in) != nil || in.URL == "" {
			return "", errors.New("http_get requires input_json.url")
		}
		u, e := url.Parse(in.URL)
		if e != nil || u.Scheme != "https" || u.Host == "" {
			return "", errors.New("http_get only permits an https URL")
		}
		req, e := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if e != nil {
			return "", e
		}
		resp, e := (&http.Client{Timeout: 20 * time.Second}).Do(req)
		if e != nil {
			return "", e
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 200000))
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return "", fmt.Errorf("http_get returned status %d", resp.StatusCode)
		}
		return string(b), nil
	case "json_validate":
		if strings.TrimSpace(t.InputJSON) != "" {
			return t.InputJSON, nil
		}
		var previous string
		err := db.QueryRow(ctx, `SELECT response FROM tasks WHERE goal_id=$1 AND step_order<$2 AND status='approved' ORDER BY step_order DESC LIMIT 1`, t.GoalID, t.StepOrder).Scan(&previous)
		if err != nil {
			return "", errors.New("json_validate requires input_json or an approved predecessor output")
		}
		return previous, nil
	default:
		prior := buildContext(ctx, t.GoalID, t.StepOrder)
		prompt := t.Prompt
		if prior != "" {
			prompt = "Approved context from previous steps:\n" + prior + "\n\nCurrent task:\n" + prompt
		}
		if feedback != "" {
			prompt += "\n\nReviewer feedback to apply:\n" + feedback
		}
		return callGroq(ctx, "You are a worker inside a Goal Engine. Produce a concrete, reviewable result. Do not claim external actions you did not perform.", prompt, 900)
	}
}
func saveArtifact(ctx context.Context, t Task, name, contentType, content string) {
	if db == nil || strings.TrimSpace(content) == "" {
		return
	}
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
	_, _ = db.Exec(ctx, `INSERT INTO engine_artifacts(goal_id,task_id,name,content_type,content,checksum) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(task_id,name) DO UPDATE SET content_type=EXCLUDED.content_type,content=EXCLUDED.content,checksum=EXCLUDED.checksum,updated_at=NOW()`, t.GoalID, t.ID, name, contentType, content, sum)
}
func saveCheckpoint(ctx context.Context, goalID, goalText, planJSON, status, taskID string, step int) {
	if db == nil || strings.TrimSpace(goalID) == "" {
		return
	}
	_, _ = db.Exec(ctx, `INSERT INTO goal_checkpoints(goal_id,goal_text,plan_json,status,last_task_id,last_step) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(goal_id) DO UPDATE SET goal_text=CASE WHEN EXCLUDED.goal_text<>'' THEN EXCLUDED.goal_text ELSE goal_checkpoints.goal_text END,plan_json=CASE WHEN EXCLUDED.plan_json<>'[]' THEN EXCLUDED.plan_json ELSE goal_checkpoints.plan_json END,status=EXCLUDED.status,last_task_id=EXCLUDED.last_task_id,last_step=EXCLUDED.last_step,version=goal_checkpoints.version+1,updated_at=NOW()`, goalID, goalText, planJSON, status, taskID, step)
}
func recordEvent(ctx context.Context, t Task, status, response, feedback, errText string) {
	_, _ = db.Exec(ctx, `INSERT INTO task_events(task_id,attempt,worker,status,response,feedback,error) VALUES($1,$2,$3,$4,$5,$6,$7)`, t.ID, t.Attempts, t.Worker, status, response, feedback, errText)
	saveCheckpoint(ctx, t.GoalID, "", "[]", status, t.ID, t.StepOrder)
}
func generateTaskHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	var req Task
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.ID == "" {
		http.Error(w, "id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 95*time.Second)
	defer c()
	tasksMu.Lock()
	defer tasksMu.Unlock()
	t, e := loadTask(ctx, req.ID)
	if e != nil {
		if req.Prompt == "" {
			http.Error(w, "task not found; prompt is required", 404)
			return
		}
		t = req
		if t.Worker == "" {
			t.Worker = "llm"
		}
		if t.Attempts < 1 {
			t.Attempts = 1
		}
		if t.MaxAttempts < 1 {
			t.MaxAttempts = 3
		}
		if t.StepOrder < 1 {
			t.StepOrder = 1
		}
		if t.Status == "" {
			t.Status = "queued"
		}
	}
	_, e = db.Exec(ctx, `INSERT INTO tasks(id,goal_id,step_order,depends_on,attempts,max_attempts,worker,validator,input_json,prompt,response,status,user_feedback) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'',$11,$12) ON CONFLICT(id) DO NOTHING`, t.ID, t.GoalID, t.StepOrder, t.DependsOn, t.Attempts, t.MaxAttempts, t.Worker, t.Validator, t.InputJSON, t.Prompt, t.Status, t.UserFeedback)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	if t.DependsOn != "" {
		var dep string
		if e = db.QueryRow(ctx, `SELECT status FROM tasks WHERE id=$1`, t.DependsOn).Scan(&dep); e != nil || dep != "approved" {
			http.Error(w, "dependency is not approved", 409)
			return
		}
	}
	if t.Worker == "manual" {
		http.Error(w, "manual worker requires a human action", 409)
		return
	}
	if t.Attempts > t.MaxAttempts {
		http.Error(w, "maximum attempts exceeded", 409)
		return
	}
	_, _ = db.Exec(ctx, `UPDATE tasks SET status='running' WHERE id=$1`, t.ID)
	out, e := runWorker(ctx, t, "")
	if e == nil {
		e = validateOutput(t.Worker, t.Validator, out, t.InputJSON)
	}
	if e != nil {
		_, _ = db.Exec(ctx, `UPDATE tasks SET status=CASE WHEN attempts>=max_attempts THEN 'failed' ELSE 'queued' END WHERE id=$1`, t.ID)
		recordEvent(ctx, t, "failed", "", "", e.Error())
		http.Error(w, e.Error(), 422)
		return
	}
	t.Response = out
	t.Status = "awaiting_human"
	_, e = db.Exec(ctx, `UPDATE tasks SET worker=$1,response=$2,status='awaiting_human' WHERE id=$3`, t.Worker, out, t.ID)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	saveArtifact(ctx, t, "task-output", "text/plain", out)
	recordEvent(ctx, t, "awaiting_human", out, "", "")
	writeJSON(w, t)
}
func approveHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", 503)
		return
	}
	var req struct {
		ID       string `json:"id"`
		Approved bool   `json:"approved"`
		Feedback string `json:"feedback"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.ID == "" {
		http.Error(w, "id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 95*time.Second)
	defer c()
	tasksMu.Lock()
	defer tasksMu.Unlock()
	t, e := loadTask(ctx, req.ID)
	if e != nil {
		http.Error(w, "Task not found", 404)
		return
	}
	if t.Response == "" {
		http.Error(w, "task has no output to review", 409)
		return
	}
	feedback := truncate(req.Feedback, 3000)
	if req.Approved {
		_, e = db.Exec(ctx, `UPDATE tasks SET status='approved',user_feedback=$1 WHERE id=$2`, feedback, t.ID)
		if e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		t.Status = "approved"
		t.UserFeedback = feedback
		saveArtifact(ctx, t, "task-output", "text/plain", t.Response)
		recordEvent(ctx, t, "approved", t.Response, feedback, "")
		writeJSON(w, t)
		return
	}
	if t.Attempts >= t.MaxAttempts {
		http.Error(w, "maximum attempts exceeded; revise the plan or approve manually", 409)
		return
	}
	t.Attempts++
	t.UserFeedback = feedback
	out, e := runWorker(ctx, t, feedback)
	if e == nil {
		e = validateOutput(t.Worker, t.Validator, out, t.InputJSON)
	}
	if e != nil {
		_, _ = db.Exec(ctx, `UPDATE tasks SET attempts=$1,status=CASE WHEN attempts>=max_attempts THEN 'failed' ELSE 'queued' END,user_feedback=$2 WHERE id=$3`, t.Attempts, feedback, t.ID)
		recordEvent(ctx, t, "failed", "", feedback, e.Error())
		http.Error(w, e.Error(), 422)
		return
	}
	t.Response = out
	t.Status = "awaiting_human"
	_, e = db.Exec(ctx, `UPDATE tasks SET attempts=$1,response=$2,status='awaiting_human',user_feedback=$3 WHERE id=$4`, t.Attempts, out, feedback, t.ID)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	saveArtifact(ctx, t, fmt.Sprintf("task-output-attempt-%d", t.Attempts), "text/plain", out)
	saveArtifact(ctx, t, "task-output", "text/plain", out)
	recordEvent(ctx, t, "awaiting_human", out, feedback, "")
	writeJSON(w, t)
}
func historyHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || db == nil {
		http.Error(w, "not available", 400)
		return
	}
	id := r.URL.Query().Get("task_id")
	if id == "" {
		http.Error(w, "task_id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	rows, e := db.Query(ctx, `SELECT id,task_id,attempt,worker,status,response,feedback,error,created_at FROM task_events WHERE task_id=$1 ORDER BY id ASC`, id)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer rows.Close()
	out := []TaskEvent{}
	for rows.Next() {
		var x TaskEvent
		if e = rows.Scan(&x.ID, &x.TaskID, &x.Attempt, &x.Worker, &x.Status, &x.Response, &x.Feedback, &x.Error, &x.CreatedAt); e == nil {
			out = append(out, x)
		}
	}
	writeJSON(w, out)
}
func checkpointHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || db == nil {
		http.Error(w, "not available", 400)
		return
	}
	goal := r.URL.Query().Get("goal_id")
	if goal == "" {
		http.Error(w, "goal_id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	var x GoalCheckpoint
	e := db.QueryRow(ctx, `SELECT goal_id,goal_text,plan_json,status,last_task_id,last_step,updated_at FROM goal_checkpoints WHERE goal_id=$1`, goal).Scan(&x.GoalID, &x.GoalText, &x.PlanJSON, &x.Status, &x.LastTaskID, &x.LastStep, &x.UpdatedAt)
	if e != nil {
		http.Error(w, "checkpoint not found", 404)
		return
	}
	writeJSON(w, x)
}
func saveArtifactHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || db == nil {
		http.Error(w, "not available", 400)
		return
	}
	var req struct {
		GoalID      string `json:"goal_id"`
		TaskID      string `json:"task_id"`
		Name        string `json:"name"`
		ContentType string `json:"content_type"`
		Content     string `json:"content"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 1100000)).Decode(&req) != nil || strings.TrimSpace(req.GoalID) == "" || strings.TrimSpace(req.TaskID) == "" || strings.TrimSpace(req.Name) == "" || req.Content == "" {
		http.Error(w, "goal_id, task_id, name, and content are required", 400)
		return
	}
	if len([]byte(req.Content)) > 1000000 {
		http.Error(w, "artifact content exceeds 1 MB", 413)
		return
	}
	if req.ContentType == "" {
		req.ContentType = "text/plain"
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	t := Task{ID: req.TaskID, GoalID: req.GoalID}
	saveArtifact(ctx, t, req.Name, req.ContentType, req.Content)
	var out Artifact
	e := db.QueryRow(ctx, `SELECT id,goal_id,task_id,name,content_type,content,checksum,created_at,updated_at FROM engine_artifacts WHERE goal_id=$1 AND task_id=$2 AND name=$3`, req.GoalID, req.TaskID, req.Name).Scan(&out.ID, &out.GoalID, &out.TaskID, &out.Name, &out.ContentType, &out.Content, &out.Checksum, &out.CreatedAt, &out.UpdatedAt)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	writeJSON(w, out)
}
func saveBinaryArtifactHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || db == nil {
		http.Error(w, "not available", 400)
		return
	}
	const maxArtifactSize = 25 * 1024 * 1024
	r.Body = http.MaxBytesReader(w, r.Body, maxArtifactSize+1)
	if e := r.ParseMultipartForm(1 << 20); e != nil {
		http.Error(w, "invalid multipart form or artifact exceeds 25 MB", 413)
		return
	}
	goalID, taskID, name := strings.TrimSpace(r.FormValue("goal_id")), strings.TrimSpace(r.FormValue("task_id")), strings.TrimSpace(r.FormValue("name"))
	if goalID == "" || taskID == "" || name == "" {
		http.Error(w, "goal_id, task_id, and name are required", 400)
		return
	}
	file, header, e := r.FormFile("file")
	if e != nil {
		http.Error(w, "file is required", 400)
		return
	}
	defer file.Close()
	content, e := io.ReadAll(io.LimitReader(file, maxArtifactSize+1))
	if e != nil {
		http.Error(w, e.Error(), 400)
		return
	}
	if int64(len(content)) > maxArtifactSize {
		http.Error(w, "artifact exceeds 25 MB", 413)
		return
	}
	checksum := fmt.Sprintf("%x", sha256.Sum256(content))
	contentType := strings.TrimSpace(r.FormValue("content_type"))
	if contentType == "" {
		contentType = header.Header.Get("Content-Type")
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	ctx, c := context.WithTimeout(r.Context(), 90*time.Second)
	defer c()
	var existing BinaryArtifact
	e = db.QueryRow(ctx, `SELECT id,goal_id,task_id,name,content_type,content,checksum,created_at,updated_at,drive_file_id,drive_revision_id,drive_parent_id,byte_size,mime_type,upload_status,drive_updated_at FROM engine_artifacts WHERE task_id=$1 AND name=$2`, taskID, name).Scan(&existing.ID, &existing.GoalID, &existing.TaskID, &existing.Name, &existing.ContentType, &existing.Content, &existing.Checksum, &existing.CreatedAt, &existing.UpdatedAt, &existing.DriveFileID, &existing.DriveRevisionID, &existing.DriveParentID, &existing.ByteSize, &existing.MimeType, &existing.UploadStatus, &existing.DriveUpdatedAt)
	if e == nil && existing.Checksum == checksum && existing.DriveFileID != "" {
		writeJSON(w, existing)
		return
	}
	drive, e := newDriveClient()
	if e != nil {
		http.Error(w, e.Error(), 503)
		return
	}
	uploaded, e := drive.upload(ctx, name, contentType, content)
	if e != nil {
		_, _ = db.Exec(ctx, `INSERT INTO engine_artifacts(goal_id,task_id,name,content_type,content,checksum,byte_size,mime_type,upload_status) VALUES($1,$2,$3,$4,'',$5,$6,$4,'failed') ON CONFLICT(task_id,name) DO UPDATE SET content_type=EXCLUDED.content_type,checksum=EXCLUDED.checksum,byte_size=EXCLUDED.byte_size,mime_type=EXCLUDED.mime_type,upload_status='failed',updated_at=NOW()`, goalID, taskID, name, contentType, checksum, len(content))
		http.Error(w, e.Error(), 502)
		return
	}
	revision := uploaded.HeadRevision
	if revision == "" {
		revision = uploaded.Version
	}
	_, e = db.Exec(ctx, `INSERT INTO engine_artifacts(goal_id,task_id,name,content_type,content,checksum,drive_file_id,drive_revision_id,drive_parent_id,byte_size,mime_type,upload_status,drive_updated_at) VALUES($1,$2,$3,$4,'',$5,$6,$7,$8,$9,$4,'uploaded',$10) ON CONFLICT(task_id,name) DO UPDATE SET goal_id=EXCLUDED.goal_id,content_type=EXCLUDED.content_type,content='',checksum=EXCLUDED.checksum,drive_file_id=EXCLUDED.drive_file_id,drive_revision_id=EXCLUDED.drive_revision_id,drive_parent_id=EXCLUDED.drive_parent_id,byte_size=EXCLUDED.byte_size,mime_type=EXCLUDED.mime_type,upload_status='uploaded',drive_updated_at=EXCLUDED.drive_updated_at,updated_at=NOW()`, goalID, taskID, name, contentType, checksum, uploaded.ID, revision, drive.folderID, len(content), uploaded.UpdatedTime)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	e = db.QueryRow(ctx, `SELECT id,goal_id,task_id,name,content_type,content,checksum,created_at,updated_at,drive_file_id,drive_revision_id,drive_parent_id,byte_size,mime_type,upload_status,drive_updated_at FROM engine_artifacts WHERE task_id=$1 AND name=$2`, taskID, name).Scan(&existing.ID, &existing.GoalID, &existing.TaskID, &existing.Name, &existing.ContentType, &existing.Content, &existing.Checksum, &existing.CreatedAt, &existing.UpdatedAt, &existing.DriveFileID, &existing.DriveRevisionID, &existing.DriveParentID, &existing.ByteSize, &existing.MimeType, &existing.UploadStatus, &existing.DriveUpdatedAt)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	writeJSON(w, existing)
}
func downloadArtifactHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || db == nil {
		http.Error(w, "not available", 400)
		return
	}
	goalID, taskID, name := r.URL.Query().Get("goal_id"), r.URL.Query().Get("task_id"), r.URL.Query().Get("name")
	if goalID == "" || taskID == "" || name == "" {
		http.Error(w, "goal_id, task_id, and name are required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 90*time.Second)
	defer c()
	var fileID, contentType, content string
	e := db.QueryRow(ctx, `SELECT drive_file_id,COALESCE(NULLIF(mime_type,''),content_type),content FROM engine_artifacts WHERE goal_id=$1 AND task_id=$2 AND name=$3`, goalID, taskID, name).Scan(&fileID, &contentType, &content)
	if e != nil {
		http.Error(w, "artifact not found", 404)
		return
	}
	if fileID == "" {
		w.Header().Set("Content-Type", contentType)
		_, _ = io.WriteString(w, content)
		return
	}
	drive, e := newDriveClient()
	if e != nil {
		http.Error(w, e.Error(), 503)
		return
	}
	resp, e := drive.download(ctx, fileID)
	if e != nil {
		http.Error(w, e.Error(), 502)
		return
	}
	defer resp.Body.Close()
	if contentType == "" {
		contentType = resp.Header.Get("Content-Type")
	}
	w.Header().Set("Content-Type", contentType)
	_, _ = io.Copy(w, resp.Body)
}
func artifactHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || db == nil {
		http.Error(w, "not available", 400)
		return
	}
	goal := r.URL.Query().Get("goal_id")
	if goal == "" {
		http.Error(w, "goal_id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	rows, e := db.Query(ctx, `SELECT id,goal_id,task_id,name,content_type,content,checksum,created_at,updated_at FROM engine_artifacts WHERE goal_id=$1 ORDER BY id ASC LIMIT 200`, goal)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer rows.Close()
	out := []Artifact{}
	for rows.Next() {
		var x Artifact
		if rows.Scan(&x.ID, &x.GoalID, &x.TaskID, &x.Name, &x.ContentType, &x.Content, &x.Checksum, &x.CreatedAt, &x.UpdatedAt) == nil {
			out = append(out, x)
		}
	}
	writeJSON(w, out)
}
func goalStateHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || db == nil {
		http.Error(w, "not available", 400)
		return
	}
	goal := r.URL.Query().Get("goal_id")
	if goal == "" {
		http.Error(w, "goal_id is required", 400)
		return
	}
	ctx, c := context.WithTimeout(r.Context(), 10*time.Second)
	defer c()
	var checkpoint GoalCheckpoint
	e := db.QueryRow(ctx, `SELECT goal_id,goal_text,plan_json,status,last_task_id,last_step,updated_at FROM goal_checkpoints WHERE goal_id=$1`, goal).Scan(&checkpoint.GoalID, &checkpoint.GoalText, &checkpoint.PlanJSON, &checkpoint.Status, &checkpoint.LastTaskID, &checkpoint.LastStep, &checkpoint.UpdatedAt)
	if e != nil {
		http.Error(w, "goal state not found", 404)
		return
	}
	rows, e := db.Query(ctx, `SELECT id,goal_id,step_order,depends_on,attempts,max_attempts,worker,validator,input_json,prompt,response,status,user_feedback FROM tasks WHERE goal_id=$1 ORDER BY step_order ASC,id ASC LIMIT 200`, goal)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer rows.Close()
	tasks := []Task{}
	for rows.Next() {
		var t Task
		if rows.Scan(&t.ID, &t.GoalID, &t.StepOrder, &t.DependsOn, &t.Attempts, &t.MaxAttempts, &t.Worker, &t.Validator, &t.InputJSON, &t.Prompt, &t.Response, &t.Status, &t.UserFeedback) == nil {
			tasks = append(tasks, t)
		}
	}
	artifactRows, e := db.Query(ctx, `SELECT id,goal_id,task_id,name,content_type,content,checksum,created_at,updated_at FROM engine_artifacts WHERE goal_id=$1 ORDER BY id ASC LIMIT 200`, goal)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	defer artifactRows.Close()
	artifacts := []Artifact{}
	for artifactRows.Next() {
		var a Artifact
		if artifactRows.Scan(&a.ID, &a.GoalID, &a.TaskID, &a.Name, &a.ContentType, &a.Content, &a.Checksum, &a.CreatedAt, &a.UpdatedAt) == nil {
			artifacts = append(artifacts, a)
		}
	}
	writeJSON(w, map[string]any{"checkpoint": checkpoint, "tasks": tasks, "artifacts": artifacts})
}
func main() {
	if e := initDB(); e != nil {
		log.Printf("DB warning: %v", e)
	} else {
		defer db.Close()
	}
	http.HandleFunc("/", homeHandler)
	http.HandleFunc("/status", statusHandler)
	http.HandleFunc("/workers", workerHandler)
	http.HandleFunc("/tasks", taskHandler)
	http.HandleFunc("/tasks/history", historyHandler)
	http.HandleFunc("/goals/checkpoint", checkpointHandler)
	http.HandleFunc("/goals/artifacts", artifactHandler)
	http.HandleFunc("/goals/state", goalStateHandler)
	http.HandleFunc("/artifacts/save", saveArtifactHandler)
	http.HandleFunc("/artifacts/save-binary", saveBinaryArtifactHandler)
	http.HandleFunc("/artifacts/download", downloadArtifactHandler)
	http.HandleFunc("/goals/plan", planGoalHandler)
	http.HandleFunc("/tasks/generate", generateTaskHandler)
	http.HandleFunc("/tasks/approve", approveHandler)
	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}
	log.Printf("Starting extensible Goal Engine on port %s", port)
	log.Fatal(http.ListenAndServe("0.0.0.0:"+port, nil))
}
