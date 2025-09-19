import configparser
import os

phaser = configparser.ConfigParser()
phaser.read(os.path.join(os.path.dirname(__file__), "config", "config.local"))

YOUTUBE_API_KEY = phaser.get("youtube", "API_KEY")
PLAYLIST_ID = phaser.get("youtube", "PLAYLIST_ID")