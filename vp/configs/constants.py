import os

# === Private/user-specific (defaults here, override in user_config.py) ===
AUDIO_DOWNLOAD_DIR = None
JSON_PATH = None
S3_PREFIX = None
NUM_WORKERS = None
GPU_NUMBERS = None # e.g. "0,1,2,3,4,5,6"

try:
    from .user_config import *  # override private settings
except ImportError:
    pass

# === Shared settings (public) ===
_PATH_TO_PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
_PATH_TO_VP_CRAWLING = f"{_PATH_TO_PROJECT_ROOT}/vp/crawling"

# Directory
LOG_DIR = f"{_PATH_TO_VP_CRAWLING}/logs"
COOKIES_FILE_DIR = '/home/minhee/musicals/metadata_crawling/cookies'
CKPT_DIR = f"{_PATH_TO_PROJECT_ROOT}/ckpt"
DAFTPUNK_DIR = "/home/minhee/musicals/metadata_crawling/musical_dataset"

# Video List
VIDEO_CSV_PATH = f'{DAFTPUNK_DIR}/db/videos.csv'

# Clip info
YT_CLIP_INFO_JSON_PATH = f"{_PATH_TO_PROJECT_ROOT}/yt_dataset.json"

# Log file path
# FAILED_LOG = f"{LOG_DIR}/failed_ids_clip.txt"
FAILED_LOG = f"{LOG_DIR}/musical_failed_ids.csv"
UPLOAD_FAILED_LOG = f"{LOG_DIR}/musical_upload_failed_ids.txt"
COMPLETED_LOG = f"{LOG_DIR}/musical_completed.txt"

# S3
S3_BUCKET = "maclab-youtube-crawl"

# Clipping after PANN inference
PANN_CLIP_DURATION_SEC = 20
MUSIC_LOGIT_THRESHOLD = 0.7
CLIP_PADDING_SEC = 5
MAX_CLIP_SEC = 30