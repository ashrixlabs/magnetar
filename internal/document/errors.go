package document

import "errors"

var (
    ErrDocumentNotFound = errors.New("document not found")
    ErrDocumentExists   = errors.New("document already exists")
    ErrVersionExists    = errors.New("document version already exists")
)

