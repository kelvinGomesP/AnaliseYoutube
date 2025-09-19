import requests
import json
from constants import YOUTUBE_API_KEY, PLAYLIST_ID
from pprint import pprint
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers='localhost:9092')

def fetch_page(url, parameters, page_token=None):
    """Busca uma página da API do YouTube"""
    params = {**parameters, 'key': YOUTUBE_API_KEY}
    if page_token:
        params['pageToken'] = page_token

    response = requests.get(url, params=params)
    payload = response.json()
    return payload

def fetch_page_list(url, parameters):
    """Itera sobre todas as páginas da playlist"""
    page_token = None
    while True:
        payload = fetch_page(url, parameters, page_token)
        yield from payload.get('items', [])
        page_token = payload.get('nextPageToken')
        if not page_token:
            break

def extract_video_info(video_data):
    """
    Extrai campos essenciais de um vídeo:
    video_id, title, views, likes, comments, favorites
    """
    items = video_data.get('items', [])
    if not items:
        return None

    video = items[0]
    snippet = video.get('snippet', {})
    statistics = video.get('statistics', {})

    return {
        "video_id": video.get('id'),
        "titulo": snippet.get('title'),
        "views": int(statistics.get('viewCount', 0)),
        "likes": int(statistics.get('likeCount', 0)),
        "comentarios": int(statistics.get('commentCount', 0)),
        "favoritos": int(statistics.get('favoriteCount', 0))
    }

if __name__ == "__main__":
    # Endpoint da playlist
    playlist_url = "https://www.googleapis.com/youtube/v3/playlistItems"
    playlist_params = {
        "playlistId": PLAYLIST_ID,
        "part": "snippet,contentDetails,status",
        "maxResults": 10  # Aumentado para mais vídeos de teste
    }

    # Itera sobre vídeos da playlist
    for video_item in fetch_page_list(playlist_url, playlist_params):
        video_id = video_item['contentDetails']['videoId']

        # Busca detalhes do vídeo
        video_url = "https://www.googleapis.com/youtube/v3/videos"
        video_params = {
            "id": video_id,
            "part": "snippet,statistics"
        }
        video_data = fetch_page(video_url, video_params)

        info = extract_video_info(video_data)
        if info:
            print("Video Info:")
            pprint(info)

            # Envio com try/except para capturar erros
            try:
                future = producer.send(
                    'youtube_videos',
                    json.dumps(info).encode('utf-8'),
                    key=video_id.encode('utf-8')
                )
                future.get(timeout=10)  # Aguarda confirmação de envio
                print(f"Mensagem enviada com sucesso para video_id: {video_id}")
            except Exception as e:
                print(f"Erro ao enviar mensagem para video_id {video_id}: {e}")

    # Garante envio das mensagens
    producer.flush()
    print("Produção finalizada.")