package cluster

type Peer struct {
	ID       string `json:"id"`
	URL      string `json:"url"`
	Role     string `json:"role"`
	Priority int    `json:"priority"`
}

type BonusWorker struct {
	ID   string `json:"id"`
	URL  string `json:"url"`
	Kind string `json:"kind"`
}

type ColumnSpec struct {
	Name          string `json:"name"`
	Type          string `json:"type"`
	Nullable      bool   `json:"nullable"`
	PrimaryKey    bool   `json:"primary_key"`
	AutoIncrement bool   `json:"auto_increment"`
}

type DatabaseRequest struct {
	Name string `json:"name"`
}

type TableRequest struct {
	Database string       `json:"database"`
	Table    string       `json:"table"`
	Columns  []ColumnSpec `json:"columns"`
}

type RecordInsertRequest struct {
	Database string         `json:"database"`
	Table    string         `json:"table"`
	Values   map[string]any `json:"values"`
}

type RecordUpdateRequest struct {
	Database string         `json:"database"`
	Table    string         `json:"table"`
	Values   map[string]any `json:"values"`
	Filters  map[string]any `json:"filters"`
}

type RecordDeleteRequest struct {
	Database string         `json:"database"`
	Table    string         `json:"table"`
	Filters  map[string]any `json:"filters"`
}

type ReplicationMessage struct {
	Action string `json:"action"`
	Body   any    `json:"body"`
}

type MapReduceRequest struct {
	FilePath   string `json:"file_path"`
	ChunkLines int    `json:"chunk_lines"`
}

type WordCountJob struct {
	Chunk string `json:"chunk"`
}

type WordCountResult struct {
	Counts map[string]int `json:"counts"`
}

type ReduceWordCountRequest struct {
	Partials []map[string]int `json:"partials"`
}

type BonusTaskRequest struct {
	Text string `json:"text"`
}
