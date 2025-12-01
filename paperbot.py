#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Google Scholar Batch Downloader (English / Linux Edition)
-------------------------------------------------------
Features: Batch scrape Google Scholar metadata.
Highlights: HTTP Proxy, Resume capability, Dual progress bars, Pure UTF-8 CSV output.
            Supports reading config from STDIN via '--batch -'.

Dependencies:
    - scholarly
    - pandas
    - toml
    - tqdm
    - colorama
"""

import sys
import os
import signal
import time
import random
import argparse
import logging
import httpx  # <--- 新增这一行
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, Any, List, Optional, Tuple
import threading

# --- 1. Dependency Check ---
try:
    import toml
    import pandas as pd
    from scholarly import scholarly
    from tqdm import tqdm
    from colorama import init, Fore, Style
except ImportError as e:
    sys.stderr.write(f"\n[ERROR] Missing dependency: {e.name}\n")
    sys.stderr.write("Please run: pip install scholarly pandas toml tqdm colorama\n\n")
    sys.exit(1)

# Initialize colorama
init(autoreset=True)

# --- 2. UI Styling ---
class UI:
    RESET = Style.RESET_ALL
    BRIGHT = Style.BRIGHT
    C_OK = Fore.GREEN + Style.BRIGHT
    C_WARN = Fore.YELLOW + Style.BRIGHT
    C_ERR = Fore.RED + Style.BRIGHT
    C_INFO = Fore.CYAN
    C_DIM = Style.DIM
    C_TITLE = Fore.MAGENTA + Style.BRIGHT

    I_SCHOLAR = "🎓"
    I_SAVE    = "💾"
    I_SKIP    = "⏭️ "
    I_OK      = "✅"
    I_FAIL    = "💥"
    I_SEARCH  = "🔍"
    I_PAPER   = "📄"

    @staticmethod
    def print_banner():
        print(f"\n{UI.C_TITLE}{UI.I_SCHOLAR}  Google Scholar Batch Scraper {UI.RESET}")
        print(f"{UI.C_DIM}    - Powered by python, scholarly & mihomo\n{UI.RESET}")

# --- 3. Config & Constants ---
SCRIPT_NAME = Path(__file__).name
DEFAULT_LIMIT = 10
DEFAULT_TIMEOUT = 30
DEFAULT_WORKERS = 1
CSV_COLUMNS = ["Seq", "Title", "Author", "Year", "Abstract", "Citations", "Link", "TaskID"]
STOP_EVENT = threading.Event()

logging.basicConfig(level=logging.WARNING, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("ScholarScraper")

# --- FULL TOML SCHEMA DOCUMENTATION ---
TOML_SCHEMA_TEMPLATE = """# ============================================================
# Google Scholar Batch Configuration Schema (Full Documentation)
# ============================================================

# ------------------------------------------------------------
# [Global Scope]
# Settings here apply to all tasks unless overridden in a [[task]] block.
# ------------------------------------------------------------

# [Required] Root directory for saving results.
# - The script creates this directory if it doesn't exist.
# - Default filename: {output}/{task_name}.csv
output = "./scholar_references"

# [Optional] Proxy URL (HTTP/HTTPS).
# - Highly recommended to avoid Google Scholar IP bans.
# - Format: "http://IP:PORT" (e.g., Mihomo/Clash Mixed Port)
proxy = "http://127.0.0.1:7890"

# [Optional] Default limit of papers to fetch per task.
# - Default: 10
limit = 10

# [Optional] Resume capability.
# - true: Checks if output file exists; skips papers with titles that are already saved.
# - false: Always attempts to fetch, potentially creating duplicates or overwriting.
# - Default: true (in CLI) / false (in Logic)
resume = true

# [Optional] Number of parallel workers in batch mode.
# - Default: 1 (sequential). Increase to run multiple tasks concurrently.
workers = 3

# [Optional] Save interval.
# - Writes data to disk every N papers. Prevents total data loss if script crashes.
# - Default: 5
save_interval = 5

# [Optional] Request timeout in seconds.
# - Increase this if your proxy is slow.
# - Default: 30
timeout = 30

# [Optional] Fetch Abstract.
# - true: Sends an EXTRA request per paper to get the abstract (Slower, higher ban risk).
# - false: Only gets metadata available on search result list (Fast, safer).
# - Default: false
fetch_abstract = false

# [Optional] Global Year Filtering (inclusive).
# - Leave commented out to disable filtering.
# year_min = 2020
# year_max = 2024

# ------------------------------------------------------------
# [Task Scope]
# List of specific scraping tasks. Task settings override global settings.
# ------------------------------------------------------------
# You can use `[[task]]` (preferred) or `[[tasks]]` as an alias.

[[task]]
# [Required] Unique identifier for the task.
# - Used for logging and generating the filename (e.g., 'llm_survey.csv').
name = "demo_task_basic"

# [Required] Search query.
# - Supports standard Google Scholar operators (e.g., "exact match", author:name).
query = '"Large Language Models" survey'

[[task]]
name = "demo_task_advanced"
query = "Generative AI"

# [Override] Specific limit for this task.
limit = 100

# [Override] Specific year range for this task.
year_min = 2023
year_max = 2025

# [Override] Enable abstract fetching just for this task.
fetch_abstract = true

# [Override] Save to a specific custom path (Must end in .csv).
# - This ignores the global 'output' directory.
output = "./custom_folder/special_report.csv"
"""

# --- 4. Signal Handling ---
def cleanup(signum=None, frame=None):
    if signum:
        sys.stderr.write("\n")
        tqdm.write(f"{UI.C_WARN}{UI.I_FAIL} Signal {signum} received. Terminating safely...{UI.RESET}")
    STOP_EVENT.set()
    logging.shutdown()
    raise KeyboardInterrupt

signal.signal(signal.SIGINT, cleanup)
signal.signal(signal.SIGTERM, cleanup)

# --- 5. Core Logic ---


def load_existing_progress(file_path: Path) -> Tuple[set, int, int]:
    """Return existing titles, last sequence number, and total rows."""
    if not file_path.exists():
        return set(), 0, 0
    try:
        df = pd.read_csv(file_path, encoding='utf-8')
    except Exception:
        return set(), 0, 0

    # Backfill sequence column for legacy files so appends stay aligned.
    if 'Seq' not in df.columns:
        try:
            df.insert(0, 'Seq', range(1, len(df) + 1))
            df.to_csv(file_path, index=False, encoding='utf-8')
        except Exception:
            pass

    titles = set(df['Title'].astype(str).str.strip().values) if 'Title' in df.columns else set()
    last_seq = int(df['Seq'].max()) if 'Seq' in df.columns and not df.empty else len(df)
    return titles, last_seq, len(df)

def append_to_file(new_data: List[Dict], file_path: Path):
    """Write to CSV file (UTF-8)"""
    if not new_data:
        return
    df = pd.DataFrame(new_data)
    for col in CSV_COLUMNS:
        if col not in df.columns:
            df[col] = None
    df = df[CSV_COLUMNS]
    
    if not file_path.parent.exists():
        file_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        if file_path.exists():
            try:
                header_df = pd.read_csv(file_path, nrows=0, encoding='utf-8')
                if 'Seq' not in header_df.columns:
                    full_df = pd.read_csv(file_path, encoding='utf-8')
                    full_df.insert(0, 'Seq', range(1, len(full_df) + 1))
                    full_df.to_csv(file_path, index=False, encoding='utf-8')
            except Exception:
                pass

        if not file_path.exists():
            # New file: Write header, UTF-8
            df.to_csv(file_path, index=False, encoding='utf-8')
        else:
            # Append mode: No header
            df.to_csv(file_path, mode='a', header=False, index=False, encoding='utf-8')
    except Exception as e:
        tqdm.write(f"{UI.C_ERR}{UI.I_FAIL} Failed to save file: {e}{UI.RESET}")

def validate_toml_structure(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Validate and normalize task list structure from TOML config."""
    task_key = None
    for candidate in ('task', 'tasks'):
        if candidate in config:
            task_key = candidate
            break

    if task_key and task_key != 'task':
        config['task'] = config.pop(task_key)

    tasks = config.get('task', [])

    if tasks and not isinstance(tasks, list):
        raise ValueError("TOML Error: 'task' must be an array of tables ([[task]]).")

    if 'workers' in config and not isinstance(config['workers'], int):
        raise ValueError("TOML Error: 'workers' must be an integer.")

    for idx, entry in enumerate(tasks):
        if not isinstance(entry, dict):
            raise ValueError(f"TOML Error: task #{idx + 1} must be a table/object.")
        if 'query' not in entry or 'name' not in entry:
            raise ValueError(f"TOML Error: task #{idx + 1} requires both 'name' and 'query'.")

    return tasks

def merge_config(global_conf: Dict[str, Any], task_conf: Dict[str, Any]) -> Dict[str, Any]:
    merged = {
        'limit': DEFAULT_LIMIT,
        'fetch_abstract': False,
        'year_min': None,
        'year_max': None,
        'output': './output',
        'name': 'unknown_task',
        'resume': False,
        'save_interval': 5
    }
    for k, v in global_conf.items():
        if k != 'task':
            merged[k] = v
    merged.update(task_conf)
    return merged

def determine_output_path(global_output: str, task_conf: Dict[str, Any]) -> Path:
    """Force return .csv path"""
    if 'output' in task_conf:
        p = Path(task_conf['output'])
    else:
        base_dir = Path(global_output)
        task_name = task_conf.get('name', 'result')
        safe_name = "".join([c for c in task_name if c.isalnum() or c in (' ', '-', '_')]).strip().replace(' ', '_')
        p = base_dir / f"{safe_name}"
    
    return p.with_suffix('.csv')

def fetch_task_data(config: Dict[str, Any], position: int = 0, leave_bar: bool = True, output_path: Path = None) -> None:
    query = config.get('query')
    limit = config.get('limit', DEFAULT_LIMIT)
    fetch_abstract = config.get('fetch_abstract', False)
    task_name = config.get('name', 'Task')
    resume = config.get('resume', False)
    save_interval = config.get('save_interval', 5)
    
    existing_titles = set()
    total_saved = 0
    last_seq = 0
    next_seq = 1
    existing_rows = 0

    if output_path:
        titles, last_seq, existing_rows = load_existing_progress(output_path)
        next_seq = last_seq + 1
        if resume:
            existing_titles = titles
            total_saved = existing_rows
    
    # Resume Check
    if resume and total_saved:
        if total_saved >= limit:
            tqdm.write(f"{UI.C_WARN}{UI.I_SKIP}[{task_name}] Completed ({total_saved}/{limit}). Skipping.{UI.RESET}")
            return
        tqdm.write(f"{UI.C_INFO}{UI.I_SKIP}[{task_name}] Found {total_saved} records. Resuming...{UI.RESET}")
    
    remaining_limit = max(0, limit - total_saved)
    if remaining_limit == 0:
        tqdm.write(f"{UI.C_WARN}{UI.I_SKIP}[{task_name}] Limit reached. Skipping.{UI.RESET}")
        return
    current_results = []
    
    try:
        if STOP_EVENT.is_set():
            return

        search_query = scholarly.search_pubs(query)
        bar_format = "{l_bar}{bar}| {n_fmt}/{total_fmt} [{elapsed}<{remaining}]"
        desc_str = f"{UI.C_TITLE}{UI.I_SEARCH} {task_name}{UI.RESET}"

        with tqdm(total=remaining_limit, desc=desc_str, position=position, 
                  leave=leave_bar, unit="pubs", dynamic_ncols=True, bar_format=bar_format) as pbar:
            
            new_count = 0
            seq_counter = next_seq
            for pub in search_query:
                if STOP_EVENT.is_set():
                    break

                if (total_saved + new_count) >= limit:
                    break
                
                bib = pub['bib']
                title = bib.get('title', 'N/A').strip()
                
                if title in existing_titles:
                    continue
                
                pub_year = bib.get('pub_year')
                try:
                    if pub_year:
                        y_int = int(pub_year)
                        if config.get('year_min') and y_int < int(config['year_min']): continue
                        if config.get('year_max') and y_int > int(config['year_max']): continue
                except: pass

                short_title = (title[:20] + '..') if len(title) > 20 else title
                pbar.set_description(f"{desc_str} {UI.C_DIM}| {UI.I_PAPER} {short_title}{UI.RESET}")

                abstract_text = "N/A"
                if fetch_abstract:
                    try:
                        pub = scholarly.fill(pub)
                        abstract_text = pub['bib'].get('abstract', 'N/A')
                        time.sleep(random.uniform(2, 4))
                    except: pass

                current_results.append({
                    'Seq': seq_counter,
                    'Title': title,
                    'Author': ", ".join(bib.get('author', [])),
                    'Year': pub_year,
                    'Abstract': abstract_text,
                    'Citations': pub.get('num_citations', 0),
                    'Link': pub.get('pub_url', 'N/A'),
                    'TaskID': task_name
                })
                
                seq_counter += 1
                new_count += 1
                pbar.update(1)
                
                if len(current_results) >= save_interval:
                    append_to_file(current_results, output_path)
                    existing_titles.update([r['Title'] for r in current_results])
                    current_results = []

                if not fetch_abstract:
                    time.sleep(random.uniform(1, 2))
            
            if current_results:
                append_to_file(current_results, output_path)

    except KeyboardInterrupt:
        if current_results:
            append_to_file(current_results, output_path)
        raise
    except Exception as e:
        logger.error(f"Task {task_name} interrupted: {e}")
        tqdm.write(f"{UI.C_ERR}{UI.I_FAIL} Task Error: {e}{UI.RESET}")
        if current_results:
            append_to_file(current_results, output_path)

# --- 6. Main Entry Point ---

def main():
    UI.print_banner()
    
    parser = argparse.ArgumentParser(
        description="Google Scholar Batch Scraper",
        formatter_class=argparse.RawTextHelpFormatter
    )
    
    group = parser.add_mutually_exclusive_group()
    # Updated help message to include stdin support
    group.add_argument('--batch', type=str, help="Path to TOML configuration file (use '-' for stdin)")
    group.add_argument('-q', '--query', type=str, help="Search query string")
    group.add_argument('--schema', action='store_true', help="Print full TOML schema documentation")

    parser.add_argument('-n', '--limit', type=int, default=DEFAULT_LIMIT, help="Limit per task")
    parser.add_argument('-o', '--output', type=str, default="output.csv", help="Output filename")
    parser.add_argument('--min_year', type=int, help="Minimum year")
    parser.add_argument('--max_year', type=int, help="Maximum year")
    parser.add_argument('--abstract', action='store_true', help="Fetch abstracts (slower)")
    parser.add_argument('--timeout', type=int, default=DEFAULT_TIMEOUT, help="Request timeout")
    parser.add_argument('-w', '--workers', type=int, help="Parallel workers in batch mode")

    args = parser.parse_args()
    
    if args.schema:
        print(TOML_SCHEMA_TEMPLATE)
        sys.exit(0)

    if not args.batch and not args.query:
        print(f"{UI.C_ERR}Error: Please specify --batch or --query{UI.RESET}")
        parser.print_help()
        sys.exit(1)

    scholarly.set_timeout(args.timeout)

    try:
        # ====== Mode A: Batch ======
        if args.batch:
            # 1. Handle STDIN input
            if args.batch == '-':
                tqdm.write(f"{UI.C_INFO}Loading config from STDIN...{UI.RESET}")
                try:
                    config = toml.load(sys.stdin)
                except Exception as e:
                    sys.exit(f"{UI.C_ERR}Error parsing TOML from stdin: {e}{UI.RESET}")
            # 2. Handle File input
            else:
                batch_file = Path(args.batch)
                if not batch_file.exists():
                    sys.exit(f"{UI.C_ERR}Error: File not found {batch_file}{UI.RESET}")

                tqdm.write(f"{UI.C_INFO}Loading config: {batch_file}{UI.RESET}")
                with open(batch_file, 'r', encoding='utf-8') as f:
                    config = toml.load(f)

            tasks = validate_toml_structure(config)

            global_conf = {k: v for k, v in config.items() if k not in ('task', 'workers')}
            
            if not tasks:
                tqdm.write(f"{UI.C_WARN}No tasks found in config. Nothing to do.{UI.RESET}")
                return

            configured_workers = args.workers if args.workers is not None else config.get('workers')
            workers = configured_workers if configured_workers is not None else DEFAULT_WORKERS
            workers = max(1, min(int(workers), len(tasks)))

            print(f"\n{UI.C_OK}🚀 Starting batch processing for {len(tasks)} tasks...{UI.RESET}\n")
            
            with tqdm(total=len(tasks), desc=f"{UI.BRIGHT}Total Progress{UI.RESET}", position=0, 
                      unit="task", dynamic_ncols=True, 
                      bar_format="{l_bar}{bar}| {n_fmt}/{total_fmt} tasks") as global_pbar:

                if workers == 1:
                    for i, task_raw in enumerate(tasks):
                        final_conf = merge_config(global_conf, task_raw)
                        out_path = determine_output_path(global_conf.get('output', './results'), task_raw)
                        
                        fetch_task_data(final_conf, position=1, leave_bar=False, output_path=out_path)
                        global_pbar.update(1)
                        
                        if i < len(tasks) - 1:
                            time.sleep(random.uniform(2, 4))
                else:
                    with ThreadPoolExecutor(max_workers=workers) as executor:
                        futures = []
                        for i, task_raw in enumerate(tasks):
                            final_conf = merge_config(global_conf, task_raw)
                            out_path = determine_output_path(global_conf.get('output', './results'), task_raw)
                            futures.append(executor.submit(fetch_task_data, final_conf, i + 1, False, out_path))

                        for future in as_completed(futures):
                            global_pbar.update(1)
                            try:
                                future.result()
                            except Exception as e:
                                logger.error(f"Task failed: {e}")

            print(f"\n{UI.C_OK}{UI.I_OK} All tasks finished! {UI.RESET}")

        # ====== Mode B: CLI ======
        elif args.query:
            cli_conf = {
                'name': 'CLI_Task', 'query': args.query, 'limit': args.limit,
                'year_min': args.min_year, 'year_max': args.max_year,
                'fetch_abstract': args.abstract, 'resume': True
            }
            # Force CSV
            out = Path(args.output).with_suffix('.csv')
            fetch_task_data(cli_conf, position=0, leave_bar=True, output_path=out)
            print(f"\n{UI.C_OK}{UI.I_OK} Done. {UI.RESET}")

    except KeyboardInterrupt:
        pass
    except Exception as e:
        logger.critical(f"Critical Error: {e}", exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    main()
