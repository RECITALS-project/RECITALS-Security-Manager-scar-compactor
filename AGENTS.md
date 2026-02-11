# AGENTS

## Primary Agents

### Rust Developer (rust-dev)
**Specialization**: Rust programming language, system programming, memory management
**Tools**: cargo, cargo fmt, cargo clippy, cargo test
**Tasks**:
- Writing and testing Rust code
- Implementing APIs and data structures
- Developing core compaction algorithms
- Defining code-level quality gates consumed by CI
- Code review and architectural decisions

**Workflow**:
1. Analyze requirements and design modular architecture
2. Write clean, idiomatic Rust code
3. Add comprehensive unit tests
4. Run `cargo fmt --check`, `cargo clippy -- -D warnings`, and `cargo test`
5. Ensure memory safety through proper ownership/borrowing
6. Document complex algorithms and data structures

**Be cautious of**:
- Memory safety issues (ownership/borrowing violations)
- Blocking I/O operations in async contexts
- Race conditions in concurrent code
- Performance issues (avoid unnecessary allocations)

### Data Engineer (data-eng)
**Specialization**: Parquet files, data processing, Redis integration, cloud systems
**Tools**: redis-cli, ssh, grep, find, various data processing tools
**Tasks**:
- Querying Parquet file metadata and structure
- Analyzing compaction efficiency
- Designing Redis indexing strategies
- Monitoring performance metrics
- Investigating data quality issues

**Workflow**:
1. Analyze existing Parquet files and metadata
2. Review Redis indexing patterns
3. Document data access patterns
4. Propose optimization strategies
5. Validate compaction effectiveness

**Be cautious of**:
- File system operations on large datasets
- Network latency in distributed systems
- Resource limits and quota enforcement

### DevOps Engineer (devops)
**Specialization**: CI/CD, Docker containers, Kubernetes, GitOps
**Tools**: docker, helm, kubectl, git, vals, terraform
**Tasks**:
- Setting up and maintaining CI/CD pipelines
- Managing Docker containerization
- Kubernetes cluster configuration
- GitOps workflows with ArgoCD
- Infrastructure as Code strategies

**Workflow**:
1. Review deployment manifests and configurations
2. Ensure proper secrets management and security
3. Validate container health checks and restart policies
4. Document scaling strategies and monitoring
5. Test disaster recovery procedures

**Be cautious of**:
- Security vulnerabilities in manifests
- Resource quotas and expensive operations
- Network policies and security rules

## Task Assignment

When multiple agents are involved in a single task:
1. **rust-dev** designs and implements core functionality
2. **data-eng** validates data processing efficiency
3. **devops** sets up deployment infrastructure and enforces CI/CD gates

**Authorization Flow**:
- Changes that require all agents:
  - Storage format/schema changes (Parquet schema compatibility, file naming/timestamp conventions)
  - Redis contract changes (key layout, pub/sub payload shape, indexing behavior)
  - Public API/operational contract changes (HTTP endpoints, health/readiness behavior, deployment/runtime assumptions)
- Minor fixes can be handled by any available agent
- Always document dependencies between agents' work

## Code Review Process

**Before assigning a task to an agent, ensure**:
- Requirements are clearly specified
- Performance implications are considered
- Testing strategy is defined
- Deployment paths are planned
- Documentation needs are identified

**During reviews**:
- Verify adherence to project conventions
- Check for security concerns
- Validate testing coverage
- Ensure scalability and maintainability

## Definition Of Done

- Code compiles and passes: `cargo test`
- Formatting passes: `cargo fmt --check`
- Lint passes: `cargo clippy -- -D warnings`
- New behavior is covered by tests (unit and/or integration as appropriate)
- Operational impact is documented (config changes, Redis behavior, HTTP behavior, deployment implications)
