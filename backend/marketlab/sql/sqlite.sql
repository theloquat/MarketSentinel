CREATE TABLE IF NOT EXISTS datasets(id TEXT PRIMARY KEY, manifest TEXT NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS series(dataset_id TEXT, id TEXT, meta TEXT NOT NULL, PRIMARY KEY(dataset_id,id));
CREATE TABLE IF NOT EXISTS sources(dataset_id TEXT, path TEXT, status TEXT, count INTEGER, detail TEXT,
    PRIMARY KEY(dataset_id,path));
CREATE TABLE IF NOT EXISTS documents(id TEXT PRIMARY KEY,dataset_id TEXT,kind TEXT,day TEXT,
    title TEXT,body TEXT,source TEXT,source_row INTEGER,raw_json TEXT,trust TEXT);
CREATE INDEX IF NOT EXISTS documents_day ON documents(dataset_id,day);
CREATE INDEX IF NOT EXISTS documents_kind ON documents(dataset_id,kind);
CREATE INDEX IF NOT EXISTS documents_query ON documents(dataset_id,kind,day DESC);
CREATE TABLE IF NOT EXISTS models(id TEXT PRIMARY KEY,card TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,spec TEXT,status TEXT,cursor INTEGER DEFAULT 0,
    total INTEGER DEFAULT 0,error TEXT,created_at TEXT,updated_at TEXT);
CREATE TABLE IF NOT EXISTS results(run_id TEXT,day TEXT,payload TEXT,PRIMARY KEY(run_id,day));
CREATE TABLE IF NOT EXISTS alerts(id TEXT PRIMARY KEY,run_id TEXT,day TEXT,payload TEXT,
    disposition TEXT DEFAULT 'open',note TEXT DEFAULT '');
CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,kind TEXT,status TEXT,detail TEXT,updated_at TEXT);
CREATE TABLE IF NOT EXISTS analyses(id TEXT PRIMARY KEY,kind TEXT,payload TEXT);
CREATE TABLE IF NOT EXISTS model_aliases(alias TEXT PRIMARY KEY,model_id TEXT,updated_at TEXT);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT,at TEXT,actor TEXT,action TEXT,subject TEXT,detail TEXT);
CREATE TABLE IF NOT EXISTS research(id TEXT PRIMARY KEY,owner TEXT,status TEXT,spec TEXT,result TEXT,created_at TEXT,updated_at TEXT);
CREATE TABLE IF NOT EXISTS pdf_pages(document_id TEXT,page INTEGER,text TEXT,PRIMARY KEY(document_id,page));
