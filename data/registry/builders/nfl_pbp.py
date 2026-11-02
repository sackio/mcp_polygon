"""nfl_pbp: nflverse play-by-play (CC-BY 4.0, attribute "nflverse") -> refdata/nfl_games_v1.parquet + refdata/nfl_plays_v1.parquet.
Source: the apis nfl-play-by-play gateway's own local files /mnt/nas/data/code/apis/nflpbp/data/pbp_YYYY.parquet (same bytes the
gateway serves; refreshed by apis daily 06:50 ET; read directly, the gateway pages 500 rows/call) + nflverse schedule
github.com/nflverse/nfldata data/games.csv (scheduled kickoff ET, closing moneylines/odds; cached .cache/nfl_games_schedule.csv).
games (one row per PLAYED game): game_id, season, season_type, week, game_date, home/away team+score, result (home margin), total,
overtime, spread_line (home favoured +), total_line, home/away_moneyline, home/away_spread_odds, over/under_odds, div_game, roof,
surface, temp, wind, weather, stadium, coaches, n_plays, kickoff_utc, end_utc, time_basis, lines_available_at, result_available_at.
  kickoff_utc = schedule gameday+gametime ET (2000+); 1999 has no gametime -> 21:00 ET on game_date (conservative: never early) (time_basis 'heuristic').
  end_utc = last play's time_of_day when season>=2005 and 2-5.5h after kickoff ('play_clock'); else kickoff+5h ('kickoff_plus_5h').
  lines_available_at = kickoff_utc: spread/total/moneylines are CLOSING lines, known at kickoff, not before.
plays (every play, all nflverse columns) + available_at = play time_of_day (UTC) if season>=2005 and within the game window, else
the game's result_available_at.
Traps: schedule gametime '09:00' pre-2006 = 21:00 ET (fixed here); 2003-2004 per-play time_of_day and start_time are ~5h early (do not use them); epa/wp/wpa/cp/xyac are nflverse MODEL outputs
recomputed with later models (look-ahead); rebuilt in full each run = latest nflverse vintage (stat corrections overwrite).
Usage: nfl_pbp.py  (full rebuild, ~2 min)."""
import glob,os,io,requests,pandas as pd,pyarrow as pa,pyarrow.parquet as pq
S='/mnt/nas/data/code/apis/nflpbp/data/';D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SC='/mnt/nas/data/code/forks/mcp_polygon/.cache/nfl_games_schedule.csv'
try:
    r=requests.get('https://raw.githubusercontent.com/nflverse/nfldata/master/data/games.csv',timeout=120);r.raise_for_status();open(SC+'.part','w').write(r.text);os.replace(SC+'.part',SC)
except Exception as e:print('schedule fetch failed, using cache',e)
sch_=pd.read_csv(SC);sch_.loc[(sch_.season<=2005)&(sch_.gametime=='09:00'),'gametime']='21:00'   # pre-2006 night games are written 12h-clock '09:00' (all Mon/Thu/Sat)
sch_=sch_[['game_id','gameday','gametime','overtime','home_moneyline','away_moneyline','home_spread_odds','away_spread_odds','over_odds','under_odds']]
now=pd.Timestamp.now(tz='UTC');G=[];W=None;F=sorted(glob.glob(S+'pbp_*.parquet'))
TY={}   # unified type per column: first non-null type across seasons (early seasons have all-null columns)
for f in F:
    for fl in pq.read_schema(f):
        if fl.name not in TY or pa.types.is_null(TY[fl.name]):TY[fl.name]=fl.type
for f in F:
    p=pd.read_parquet(f)
    p['tod']=pd.to_datetime(p.time_of_day,utc=True,errors='coerce',format='ISO8601')
    a=p.groupby('game_id').agg(season=('season','first'),season_type=('season_type','first'),week=('week','first'),game_date=('game_date','first'),
        home_team=('home_team','first'),away_team=('away_team','first'),home_score=('home_score','first'),away_score=('away_score','first'),
        result=('result','first'),total=('total','first'),spread_line=('spread_line','first'),total_line=('total_line','first'),
        div_game=('div_game','first'),roof=('roof','first'),surface=('surface','first'),temp=('temp','first'),wind=('wind','first'),
        weather=('weather','first'),stadium=('stadium','first'),home_coach=('home_coach','first'),away_coach=('away_coach','first'),
        n_plays=('play_id','size')).reset_index()
    last=p.sort_values('play_id').groupby('game_id').tod.last()
    a=a.merge(sch_,on='game_id',how='left')
    ko=pd.to_datetime(a.gameday+' '+a.gametime,errors='coerce').dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    h13=(pd.to_datetime(a.game_date)+pd.Timedelta(hours=21)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')   # 1999: no gametime -> latest kickoff of the day, so lines are never early
    a['kickoff_utc']=ko.where(ko.notna(),h13)
    e=a.game_id.map(last);dur=(e-a.kickoff_utc).dt.total_seconds()/3600
    ok=(a.season>=2005)&dur.between(2,5.5)
    a['end_utc']=e.where(ok,a.kickoff_utc+pd.Timedelta(hours=5))
    a['time_basis']=pd.Series('kickoff_plus_5h',index=a.index).mask(ok,'play_clock').mask(ko.isna(),'heuristic')
    a['lines_available_at']=a.kickoff_utc;a['result_available_at']=a.end_utc
    a=a.drop(columns=['gameday','gametime']);a['captured_at']=now;G.append(a)
    ai=a.set_index('game_id');k0=p.game_id.map(ai.kickoff_utc);k1=p.game_id.map(ai.result_available_at)
    good=(p.season>=2005)&p.tod.notna()&(p.tod>=k0-pd.Timedelta(minutes=15))&(p.tod<=k1)
    p['available_at']=p.tod.where(good,k1);p=p.drop(columns=['tod'])
    t=pa.Table.from_pandas(p,preserve_index=False)
    if W is None:sch=pa.schema([pa.field(c,TY.get(c,t.schema.field(c).type)) for c in t.column_names]);W=pq.ParquetWriter(D+'nfl_plays_v1.parquet.part',sch,compression='zstd')
    t=pa.table({c:(t[c] if c in t.column_names else pa.nulls(len(t))).cast(sch.field(c).type,safe=False) for c in sch.names},schema=sch)
    W.write_table(t)   # one row group per season
W.close();os.replace(D+'nfl_plays_v1.parquet.part',D+'nfl_plays_v1.parquet')
g=pd.concat(G,ignore_index=True).sort_values(['kickoff_utc','game_id'])
g.to_parquet(D+'nfl_games_v1.parquet.part',index=False);os.replace(D+'nfl_games_v1.parquet.part',D+'nfl_games_v1.parquet')
print('games',len(g),'plays',pq.ParquetFile(D+'nfl_plays_v1.parquet').metadata.num_rows,g.game_date.min(),g.game_date.max(),g.time_basis.value_counts().to_dict())
