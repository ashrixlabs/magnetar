package document

import "time"

type Document struct {
    ID                 string
    SourceID           string
    ExternalDocumentID string
    Filename           string
    CreatedAt          time.Time
    UpdatedAt          time.Time
}

type DocumentVersion struct {
    ID             string
    DocumentID     string
    VersionNumber  int
    ChecksumSHA256 string
    SizeBytes      int64
    ContentType    string
    ObjectKey      string
    CreatedAt      time.Time
}
