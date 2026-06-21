"""
Step 1: Split 40000_yt_videos.csv into TWO sources:
  - channels_dim.csv  -> goes to Neon (the DB source)   [one row per unique channel]
  - videos_fact.csv   -> goes to S3   (the Object Store source) [one row per video]
This is "normalization" - we separate repeated channel info from the video records.
"""
import pandas as pd

df = pd.read_csv('40000_yt_videos.csv', encoding='utf-8')

# 🗄️ DB SOURCE: one row per unique channel (this is "reference" data -> Neon Postgres)
channels_dim = (
    df[['channel_id', 'channel_name', 'subscriber_count']]
    .drop_duplicates(subset='channel_id')
    .reset_index(drop=True)
)
channels_dim.to_csv('channels_dim.csv', index=False)
print(f"channels_dim.csv -> {len(channels_dim)} unique channels")

# 📦 OBJECT STORE SOURCE: every video record, WITHOUT the channel name/subs
# (those live in Neon now - we just keep channel_id as a foreign key)
videos_fact = df.drop(columns=['channel_name', 'subscriber_count'])
videos_fact.to_csv('videos_fact.csv', index=False)
print(f"videos_fact.csv -> {len(videos_fact)} video rows")
