# Azure Blob → SharePoint ETL Pipeline

## Phase 1: Project Structure & Core Framework
- [x] Plan architecture and tooling
- [ ] Create project directory structure
- [ ] Create configuration module
- [ ] Create requirements / dependency files

## Phase 2: Source Connector (Azure Blob Storage)
- [ ] Blob inventory module (list all files, read metadata)
- [ ] Metadata extractor (name, path, size, created/modified)
- [ ] Delta-load tracker (state file for reruns)

## Phase 3: Transform / Path Mapper
- [ ] Path mapping engine (apply user-supplied mapping table)
- [ ] CSV mapping table template
- [ ] Folder merge & rename logic

## Phase 4: SharePoint Migration API Packager
- [ ] SPMT manifest XML builder (ExportSettings, FileLookup, SourceFiles, etc.)
- [ ] Content package assembler (ZIP structure)
- [ ] Azure Blob staging area writer

## Phase 5: Migration API Import & Monitor
- [ ] Create migration job via SharePoint REST/CSOM
- [ ] Poll job status and stream progress logs
- [ ] Error capture and retry logic

## Phase 6: Reporting
- [ ] Final HTML report (counts, failures, SharePoint URLs)
- [ ] CSV failure log
- [ ] Structured JSON run manifest

## Phase 7: Orchestration & Docs
- [ ] Main pipeline entry point (run.py)
- [ ] Configuration samples & README
- [ ] Docker / venv setup instructions