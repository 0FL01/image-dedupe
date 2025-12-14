#!/usr/bin/env python3
import asyncio
import hashlib
import os
import sys
import argparse
import shutil
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# --- Configuration & Styling ---
CHUNK_SIZE = 8192
RED = "\033[91m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
BOLD = "\033[1m"
RESET = "\033[0m"

class ProgressBar:
    """A custom, async-friendly progress bar."""
    def __init__(self, total, prefix='', suffix='', decimals=1, length=50, fill='█', autosize=True):
        self.total = total
        self.prefix = prefix
        self.suffix = suffix
        self.decimals = decimals
        self.length = length
        self.fill = fill
        self.autosize = autosize
        self.iteration = 0

    def print(self, iteration):
        self.iteration = iteration
        if self.autosize:
            columns = shutil.get_terminal_size().columns
            # Reserve space for text (approx logic: prefix + 10 for bar + suffix)
            # This is a basic dynamic resizing; fixed length usually preferred for stability
            max_width = columns - len(self.prefix) - len(self.suffix) - 10
            if max_width > 0:
                self.length = min(50, max_width)

        percent = ("{0:." + str(self.decimals) + "f}").format(100 * (self.iteration / float(self.total)))
        filled_length = int(self.length * self.iteration // self.total)
        bar = self.fill * filled_length + '-' * (self.length - filled_length)
        print(f'\r{self.prefix} |{bar}| {percent}% {self.suffix}', end='\r')
        if self.iteration == self.total:
            print()

def get_file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return -1

async def compute_sha256(path: Path, executor: ThreadPoolExecutor) -> str:
    """Computes SHA256 hash of a file in a separate thread."""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(executor, _hash_file_blocking, path)

def _hash_file_blocking(path: Path) -> str:
    sha256 = hashlib.sha256()
    try:
        with open(path, 'rb') as f:
            while chunk := f.read(CHUNK_SIZE):
                sha256.update(chunk)
        return sha256.hexdigest()
    except OSError:
        return ""

async def scan_directory(path: Path) -> list[Path]:
    """Recursively scans for files."""
    files = []
    print(f"{BLUE}Сканирование директории: {path}{RESET}")
    for root, _, filenames in os.walk(path):
        for name in filenames:
            files.append(Path(root) / name)
        # Yield to event loop occasionally during massive scan
        await asyncio.sleep(0) 
    return files

def format_size(size_bytes):
    for unit in ['B', 'KB', 'MB', 'GB']:
        if size_bytes < 1024.0:
            return f"{size_bytes:3.1f}{unit}"
        size_bytes /= 1024.0
    return f"{size_bytes:.1f}TB"

async def main():
    parser = argparse.ArgumentParser(description="Поиск и удаление дубликатов файлов.")
    parser.add_argument("path", nargs='?', help="Директория для поиска (необязательно)")
    parser.add_argument("--threads", type=int, default=os.cpu_count(), help="Количество потоков хеширования (по умолчанию: число ядер CPU)")
    args = parser.parse_args()

    # Interactive prompt if path is not provided
    path_str = args.path
    if not path_str:
        try:
            path_str = input(f"{BLUE}Введите путь к директории для сканирования: {RESET}").strip()
        except KeyboardInterrupt:
             print(f"\n{RED}Операция отменена.{RESET}")
             sys.exit(0)

    if not path_str:
        print(f"{RED}Ошибка: путь не указан.{RESET}")
        sys.exit(1)

    root_path = Path(path_str)
    if not root_path.exists() or not root_path.is_dir():
        print(f"{RED}Ошибка: Путь '{root_path}' не существует или не является директорией.{RESET}")
        sys.exit(1)

    # 1. Scan
    all_files = await scan_directory(root_path)
    print(f"{GREEN}Найдено {len(all_files)} файлов.{RESET}")

    if not all_files:
        print("Нет файлов для обработки.")
        return

    # 2. Group by size
    print(f"{BLUE}Группировка по размеру...{RESET}")
    size_groups = defaultdict(list)
    for p in all_files:
        s = get_file_size(p)
        if s > 0: # Ignore empty or unreadable files
            size_groups[s].append(p)
    
    # Filter groups with only 1 file
    potential_duplicates = [paths for paths in size_groups.values() if len(paths) > 1]
    total_to_hash = sum(len(group) for group in potential_duplicates)
    
    print(f"{YELLOW}Найдено {len(potential_duplicates)} групп файлов с одинаковым размером (всего {total_to_hash} файлов).{RESET}")
    if total_to_hash == 0:
        print(f"{GREEN}Дубликатов по размеру не найдено.{RESET}")
        return

    # 3. Hash files
    print(f"{BLUE}Хеширование файлов...{RESET}")
    executor = ThreadPoolExecutor(max_workers=args.threads)
    progress = ProgressBar(total_to_hash, prefix='Хеширование', suffix='Готово', length=40)
    progress.print(0)
    
    hashes = defaultdict(list)
    counter = 0
    
    # We'll use a semaphore to limit open file descriptors if the thread pool is very large
    # though usually thread pool size is the limiting factor.
    
    tasks = []
    file_map = {} # Future -> Path to track which file corresponds to which result if needed

    # Flatten the list for processing
    flat_files = [f for group in potential_duplicates for f in group]

    for f in flat_files:
        tasks.append(compute_sha256(f, executor))

    # Process as completed
    for i, coro in enumerate(asyncio.as_completed(tasks)):
        digest = await coro
        if digest:
            # We need to map back to the path. Since as_completed returns results out of order,
            # we can't zip easily unless we wrap the coroutine to return (path, hash).
            # Let's fix this in a moment. 
            pass 
        progress.print(i + 1)

    # REFACTOR HASHING LOGIC TO KEEP TRACK OF FILES
    # Re-doing the loop above to be correct
    async def hash_worker(path):
        d = await compute_sha256(path, executor)
        return path, d

    tasks = [hash_worker(f) for f in flat_files]
    
    completed_count = 0
    for coro in asyncio.as_completed(tasks):
        path, digest = await coro
        if digest:
            hashes[digest].append(path)
        completed_count += 1
        progress.print(completed_count)
    
    executor.shutdown()

    # 4. Analyze results
    duplicates = {h: paths for h, paths in hashes.items() if len(paths) > 1}
    
    if not duplicates:
        print(f"\n{GREEN}Дубликатов после хеширования не найдено.{RESET}")
        return

    print(f"\n{RED}Найдено {len(duplicates)} групп подтвержденных дубликатов:{RESET}")
    
    # 5. Interactive UI
    # Flatten duplicates for display
    # We can ask user to delete one by one or all
    
    total_wasted = 0
    for h, paths in duplicates.items():
        # First file is "original", others are dupes for calc purposes
        size = get_file_size(paths[0])
        total_wasted += size * (len(paths) - 1)

    print(f"{RED}Всего потрачено места: {format_size(total_wasted)}{RESET}\n")

    for h, paths in duplicates.items():
        print(f"{YELLOW}Группа ({format_size(get_file_size(paths[0]))}):{RESET}")
        for i, p in enumerate(paths):
            print(f"  [{i+1}] {p}")
        
        # Simple interactive loop
        while True:
            choice = input(f"{BOLD}Какую версию оставить? [1-{len(paths)}], [a]все, [n]удалить все, [s]пропустить: {RESET}").strip().lower()
            if choice == 's':
                break
            elif choice == 'a':
                break
            elif choice == 'n':
                # Delete all
                for p in paths:
                    try:
                        os.remove(p)
                        print(f"{RED}Удалено: {p}{RESET}")
                    except OSError as e:
                        print(f"Ошибка при удалении {p}: {e}")
                break
            elif choice.isdigit():
                idx = int(choice) - 1
                if 0 <= idx < len(paths):
                    keep = paths[idx]
                    for i, p in enumerate(paths):
                        if i != idx:
                            try:
                                os.remove(p)
                                print(f"{RED}Удалено: {p}{RESET}")
                            except OSError as e:
                                print(f"Ошибка при удалении {p}: {e}")
                    print(f"{GREEN}Оставлено: {keep}{RESET}")
                    break
            print("Неверный выбор.")
        print("-" * 40)

    print(f"\n{GREEN}Готово.{RESET}")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print(f"\n{RED}Операция отменена пользователем. Очистка...{RESET}")
        # In a real app with temp files, we would delete them here. 
        # Since we operate in memory, we just exit cleanly.
        sys.exit(0)
