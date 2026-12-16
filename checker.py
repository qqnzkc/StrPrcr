import random
import asyncio
import itertools
import logging
import os
import re
import sqlite3
import sys
import time
from collections import Counter
from pathlib import Path

from dotenv import load_dotenv
from telethon import TelegramClient, errors, functions

import config

BATCH_SIZE = 2000

BASE = Path(__file__).resolve().parent
load_dotenv(BASE / '.env')
VOWELS = 'aeiou'
# Нет l (похожа на I); заглавные буквы в генераторе не используются.
CONSONANTS = 'bcdfghjkmnprstvwxyz'
CLUSTERS = set('br cr dr fr gr kr pr tr vr sk sp st sv sm sn ch sh zh kh th'.split())


def acceptable(word):
    if not re.fullmatch(r'[a-z]{5}', word) or 'l' in word:
        return False
    if any(a == b for a, b in zip(word, word[1:])):
        return False
    # Максимум две согласные или две гласные подряд.
    shape = ''.join('V' if x in VOWELS else 'C' for x in word)
    if 'CCC' in shape or 'VVV' in shape:
        return False
    return all(a + b in CLUSTERS for a, b in zip(word, word[1:])
               if a in CONSONANTS and b in CONSONANTS)


def candidates():
    source = BASE / 'words.txt'
    seen = set()

    def generated():
        # Читаемые пятибуквенные варианты — сначала.
        preferred_words = (
            'radar', 'sonar', 'raven', 'river', 'mixer', 'cabin',
            'vapor', 'motor', 'robot', 'vivid', 'cider', 'siren',
            'music', 'magic', 'tiger', 'gamer', 'major', 'manor',
            'racer', 'savor', 'tamer', 'voter', 'water', 'waver',
            'wiser', 'zebra', 'retro', 'metro', 'opera', 'ocean',
            'aroma', 'arena', 'emoji', 'audio', 'radio', 'video',
            'anime', 'azure', 'sushi', 'honey', 'comet', 'cigar',
            'saber', 'tenor', 'vixen', 'fever', 'token', 'topaz',
            'piano', 'media', 'chime', 'chase', 'shape', 'shame',
            'shone', 'spice', 'spore', 'store', 'stare', 'skate',
            'smoke', 'snore', 'theme', 'nexus', 'civic',
        )

        stems = (
            'mir', 'mor', 'bor', 'dar', 'zor', 'zov', 'dim', 'dom',
            'rus', 'yar', 'vet', 'kot', 'son', 'den', 'rad', 'mag',
            'zen', 'nov', 'art', 'pix', 'fox', 'sky',
        )
        endings = ('on', 'ar', 'ex', 'ix', 'or', 'er', 'ox',
                   'en', 'in', 'ic', 'us', 'um')

        priority = []
        priority_seen = set()

        for word in preferred_words:
            if acceptable(word) and word not in priority_seen:
                priority.append(word)
                priority_seen.add(word)

        for stem in stems:
            for ending in endings:
                word = stem + ending
                if acceptable(word) and word not in priority_seen:
                    priority.append(word)
                    priority_seen.add(word)

        # Перемешанная выборка: не будет долгого старта только с ba... и be...
        pool = []
        for pattern in ('CVCVC', 'CVCCV', 'VCCVC'):
            alphabets = [
                VOWELS if letter == 'V' else CONSONANTS
                for letter in pattern
            ]
            for letters in itertools.product(*alphabets):
                word = ''.join(letters)
                if acceptable(word) and word not in priority_seen:
                    pool.append(word)

        random.Random(2025).shuffle(pool)
        yield from priority
        yield from pool

    def from_file():
        with source.open(encoding='utf-8-sig') as f:
            for line in f:
                yield line.strip().removeprefix('@').lower()

    raw = from_file() if source.exists() else generated()
    for word in raw:
        if word not in seen and acceptable(word):
            seen.add(word)
            yield word


class FloodGate:
    def __init__(self):
        self.until = 0.0

    def postpone(self, seconds):
        # Общий cooldown: другие воркеры также не посылают новые запросы.
        self.until = max(self.until, time.monotonic() + seconds)

    async def wait(self):
        while (remaining := self.until - time.monotonic()) > 0:
            await asyncio.sleep(remaining)


async def run():
    api_id = os.getenv('TG_API_ID') or config.TG_API_ID or input('api_id: ').strip()
    api_hash = os.getenv('TG_API_HASH') or config.TG_API_HASH or input('api_hash: ').strip()
    workers_count = int(os.getenv('WORKERS', str(config.WORKERS)))
    if not 1 <= workers_count <= 10:
        raise ValueError('WORKERS должен быть от 1 до 10')

    db = sqlite3.connect(BASE / 'progress.sqlite3')
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.execute('CREATE TABLE IF NOT EXISTS checked (username TEXT PRIMARY KEY, status TEXT NOT NULL)')
    db.commit()
    client = TelegramClient(str(BASE / 'checker'), int(api_id), api_hash,
                            flood_sleep_threshold=0, request_retries=5,
                            connection_retries=5, retry_delay=2,
                            timeout=20, raise_last_call_error=True)
    tasks = []
    output = None
    try:
        # start() сам спрашивает телефон, код, при необходимости пароль 2FA.
        await client.start()
        done = {row[0] for row in db.execute('SELECT username FROM checked')}
        # Восстанавливаем free-файл из БД, если прошлый запуск прервался при записи.
        free_path = BASE / 'free_usernames.txt'
        existing = set(free_path.read_text(encoding='utf-8').splitlines()) if free_path.exists() else set()
        output = free_path.open('a', encoding='utf-8', buffering=1)
        for (name,) in db.execute("SELECT username FROM checked WHERE status='free'"):
            if name not in existing:
                output.write(name + '\n')
                output.flush()
                existing.add(name)
        queue = asyncio.Queue()
        for name in itertools.islice(
                (name for name in candidates() if name not in done),
                BATCH_SIZE,
        ):
            queue.put_nowait(name)
        pending = queue.qsize()
        for _ in range(workers_count):
            queue.put_nowait(None)
        print(f'В базе: {len(done)}; к проверке: {pending}; воркеров: {workers_count}')
        stats = Counter()
        started = time.monotonic()
        gate = FloodGate()

        def save(name, status):
            # Между записью БД и файла нет await: корутины не перемешивают записи.
            db.execute('INSERT OR IGNORE INTO checked VALUES (?, ?)', (name, status))
            db.commit()
            if status == 'free':
                if name not in existing:
                    output.write(name + '\n')
                    output.flush()
                    existing.add(name)
                stats['free'] += 1
                green = '\033[92m' if sys.stdout.isatty() else ''
                reset = '\033[0m' if green else ''
                print(f'\r{green}Свободен: @{name}{reset}' + ' ' * 35)
            stats['checked'] += 1

        async def worker():
            while True:
                name = await queue.get()
                try:
                    if name is None:
                        return
                    retries = 0
                    while True:
                        await gate.wait()
                        try:
                            result = await client(functions.account.CheckUsernameRequest(username=name))
                            save(name, 'free' if result is True else 'occupied')
                            break
                        except errors.FloodWaitError as exc:
                            pause = exc.seconds + 1
                            gate.postpone(pause)
                            print(f'\rFloodWait: общая пауза {pause} с.' + ' ' * 35)
                            # gate.wait повторит ожидание, если другой ответ продлил паузу.
                            await gate.wait()
                        except errors.UsernameInvalidError:
                            save(name, 'invalid')
                            break
                        except errors.UsernameOccupiedError:
                            save(name, 'occupied')
                            break
                        except errors.UsernamePurchaseAvailableError:
                            save(name, 'purchase_required')
                            break
                        except (OSError, asyncio.TimeoutError, errors.ServerError):
                            retries += 1
                            if retries > 5:
                                raise
                            await asyncio.sleep(min(2 ** retries, 30))
                finally:
                    queue.task_done()

        async def report():
            while True:
                elapsed = max(time.monotonic() - started, .001)
                remaining = max(0, gate.until - time.monotonic())
                text = (f"За запуск: {stats['checked']}/{pending} | всего: "
                        f"{len(done) + stats['checked']} | "
                        f"{stats['checked'] / elapsed:.2f} ник/с | "
                        f"свободных +{stats['free']} (в файле {len(existing)})")
                if remaining:
                    text += f' | пауза {remaining:.0f} с'
                print('\r' + text + ' ' * 15, end='', flush=True)
                await asyncio.sleep(1)

        tasks = [asyncio.create_task(worker()) for _ in range(workers_count)]
        reporter = asyncio.create_task(report())
        tasks.append(reporter)
        await asyncio.gather(*tasks[:-1])
        print(f"\nГотово. Проверено: {stats['checked']}; свободных: {stats['free']}.")
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if output:
            output.close()
        db.close()
        await client.disconnect()


if __name__ == '__main__':
    logging.basicConfig(
        filename=str(BASE / 'checker.log'),
        level=logging.WARNING,
        format='%(asctime)s %(levelname)s %(name)s: %(message)s',
        encoding='utf-8',
    )
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print('\nОстановлено. Подтверждённые результаты сохранены.')
    except Exception as exc:
        logging.exception('Checker stopped')
        print(f'\nОстановка: {type(exc).__name__}: {exc}', file=sys.stderr)
        print('Подробности записаны в checker.log. Не публикуйте лог без проверки на личные данные.', file=sys.stderr)
        sys.exit(1)
