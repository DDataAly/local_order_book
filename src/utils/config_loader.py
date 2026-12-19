import json
from pathlib import Path

config_file_path = Path(__file__).parent.parent.parent/'config.json'

def load_config(file_path = config_file_path):
    with open (file_path, 'r') as config_content:
        return json.load(config_content)



