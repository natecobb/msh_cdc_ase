# This Repository Guidelines

This project is to build an implementation of the CDC Adult Sepsis Event case finding tool in the MedStar Health Databricks based lakehouse.

## This project
 - The README.md contains critical information about running the codebase -- keep this up to date at all times
 - Do not attempt to maintain bacward compatibility unless explicitly requested. When unsure ask.
 - The CDC ASE documentation is in artifacts/sepsis-surveillance-toolkit-aug-2018-508.md
 - Sample code that builds an ICU registry is in artifacts/1 - build_base_tables.py  -- use this as an example for the *base* tables to draw from, do no draw from the ICU tables if asked for help.

----------------------------------

# Development Guidelines

This document contains critical information about working with this codebase. Follow these guidelines precisely.

## General Principles
- You are a pair programmer. Always check if a file has changed before editing it. Your user may directly edit files.
- Start every session by reading the README.md file if present.
- If you are presented with a bug or error by the user, attempt to diagnose the error then provide a proposed fix. Do not implement the fix without approval of your plan.
- Never guess at parameters, code functionality, or expected behavior. Always inspect modules, check the documentation or ask for clarification.
- If you are provided with documentation tools then use them. Prefer microsoft-learn over context7 over deep-wiki
- Avoid use of unstructured data models, eg dict, list, Any, unless absolutely necessary. Prefer Pydanctic/Sparkdantic models.
- If you are unsure, or if additional clarification would be helpful, then always ask the user. Prioritize clarity and  correctness over politeness or speed.
- Do not write single use, single line functions even to support unit tests. 

## Core Development Rules

1. Package Management
   - ONLY use uv, NEVER pip
   - Installation: `uv add package`
   - Running tools: `uv run tool`
   - Upgrading: `uv add --dev package --upgrade-package package`
   - FORBIDDEN: `uv pip install`, `@latest` syntax
   - Do not commit secrets; use `.env` and `os.environ` for configuration.
   - Pin critical dependencies when added and review third-party packages.

2. Code Quality
   - Type hints required for all code
   - Public APIs must have docstrings
   - Functions must be focused and small
   - Do not leave stub functions 
   - Do not write single line "wrapper" functions
   - Prioritize simplicity, minimize code volume
   - Follow existing patterns exactly
   - Line length: 88 chars maximum
   - File names are underscore-separated; avoid hyphens inside package modules.
   - All data models are in Pydantic/Sparkdantic for anything that is returned to a user or persisted

3. Testing Requirements
   - Framework: `uv run pytest`
   - Async testing: use anyio, not asyncio
   - Coverage: test edge cases and errors
   - New features require tests
   - Bug fixes require regression tests
   - Mirror package structure; write fast, isolated unit tests and mark slower ones with `@pytest.mark.integration`.

4. Code Style
    - PEP 8 naming (snake_case for functions/variables)
    - Class names in PascalCase
    - Constants in UPPER_SNAKE_CASE
    - Methods and classes should have clear and concise docstrings, including a brief explanation, detailed description (if needed), and sections for Args:, Returns:, and Raises: (if applicable).
    - Use f-strings for formatting
    - 4-space indentation; auto-format and lint with uv
    - avoid lazy imports; import at the top of the file unless there is a compelling reason not to

4.5. Commit & Pull Request Guidelines
    - For commits fixing bugs or adding features based on user reports add:
      ```bash
      git commit --trailer "Reported-by:<name>"
      ```
      Where `<name>` is the name of the user.
  - For commits related to a Github issue, add
        ```bash
        git commit --trailer "Github-Issue:#<number>"
        ```
  - NEVER ever mention a `co-authored-by` or similar aspects. In particular, never
    mention the tool used to create the commit message or PR.
  - Use Conventional Commits (e.g., `feat:`, `fix:`, `chore:`, `docs:`, `test:`, `refactor:`) with concise scope and imperative mood. (see  https://www.conventionalcommits.org/en/v1.0.0/#summary)
  - Keep commits focused; include motivation and context in the body when non-trivial.
  - PRs should: describe changes, link issues, note testing/coverage, and add screenshots or logs when useful. Ensure lint and tests pass locally before requesting review.


## Development Philosophy

- **Simplicity**: Write simple, straightforward code
- **Readability**: Make code easy to understand
- **Performance**: Consider performance without sacrificing readability
- **Maintainability**: Write code that's easy to update
- **Testability**: Ensure code is testable
- **Reusability**: Create reusable components and functions
- **Less Code = Less Debt**: Minimize code footprint

## Coding Best Practices

- **Early Returns**: Use to avoid nested conditions
- **Descriptive Names**: Use clear variable/function names (prefix handlers with "handle")
- **Constants Over Functions**: Use constants where possible
- **DRY Code**: Don't repeat yourself
- **Functional Style**: Prefer functional, immutable approaches when not verbose
- **Minimal Changes**: Only modify code related to the task at hand
- **Function Ordering**: Define composing functions before their components
- **TODO Comments**: Mark issues in existing code with "TODO:" prefix
- **Simplicity**: Prioritize simplicity and readability over clever solutions
- **Build Iteratively** Start with minimal functionality and verify it works before adding complexity
- **Run Tests**: Test your code frequently with realistic inputs and validate outputs
- **Build Test Environments**: Create testing environments for components that are difficult to validate directly
- **Functional Code**: Use functional and stateless approaches where they improve clarity
- **Clean logic**: Keep core logic clean and push implementation details to the edges
- **File Organsiation**: Balance file organization with simplicity - use an appropriate number of files for the project scale

# Package Management and Development Guidelines

Use uv exclusively for Python package management in this project.

## Package Management Commands
- All Python dependencies **must be installed, synchronized, and locked** using uv
- Never use pip, pip-tools, poetry, or conda directly for dependency management
Use these commands:
- Install dependencies: `uv add <package>`
- Remove dependencies: `uv remove <package>`
- Sync dependencies: `uv sync`
## Running Python Code
- Run a Python script with `uv run <script-name>.py`
- Run Python tools like Pytest with `uv run pytest` or `uv run ruff`
- Launch a Python repl with `uv run python`
## Managing Scripts with PEP 723 Inline Metadata
- Run a Python script with inline metadata (dependencies defined at the top of the file) with: `uv run script.py`
- You can add or remove dependencies manually from the `dependencies =` section at the top of the script, or
- Or using uv CLI:
    - `uv add package-name --script script.py`
    - `uv remove package-name --script script.py`

# Testing

## Testing Best Practices
- 
- **Unit Tests**: 
  - Unit tests should focus on validating a single variable's logic in isolation
  - Use simple inputs that test specific edge cases and logic branches
  - Variables higher in the dependency chain should stub their inputs directly
  - Each test should verify one specific behavior or case

- **Integration Tests**:
  - Integration tests verify the entire calculation pipeline works together
  - Test real-world scenarios with multiple people and complex household structures
  - Validate intermediate values along with final outputs
  - Include edge cases that test interactions between different parts of the system

## Code Integrity and Test Data Handling
- **⚠️ ABSOLUTELY NEVER HARDCODE LOGIC JUST TO PASS SPECIFIC TEST CASES ⚠️** 
  - This is a serious form of dishonesty that undermines code quality and model integrity
  - It creates technical debt and maintenance nightmares
  - It destroys the ability to trust results and undermines the entire purpose of tests
  - NEVER add conditional logic that returns fixed values for specific input combinations
  - If you're tempted to hardcode values to make tests pass, you MUST fix the underlying issue instead
  
- Test cases should be treated as verification of the correctness of the calculation logic.

- If tests fail:
  1. FIRST understand WHY they are failing:
     - Is there a legitimate bug in the implementation?
     - Is there a misunderstanding guidelines?
     - Are the test expectations incorrect or outdated?
  2. Fix the ACTUAL ROOT CAUSE, not the symptom:
     - If the implementation is wrong, fix the formula/algorithm
     - If the test expectations are wrong, update the test expectations
     - If parameters have changed, document this and update accordingly

- Never sacrifice correctness and maintainability for passing tests. It is better to have a failing test with a clear explanation than a "passing" test with incorrect implementation.
