import json, hashlib
import pandas as pd
from regime.pandas_compat import MONTH_END
from regime._02_feature_normalizer import normalize_features
from regime._03_metric_scorer import score_metrics
from regime._04_asof_aligner import align_metric_scores_asof
from regime._05_dimension_scorer import score_dimensions
from regime._06_axis_engine import score_axes
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
rows=[]
for i,d in enumerate(pd.date_range('2010-01-31',periods=150,freq=MONTH_END)):
 for f,k,m in [('redfin_median_sale_price_level','median_sale_price',1.0),('redfin_median_ppsf_level','median_ppsf',2.0),('redfin_inventory_level','active_inventory',3.0),('laus_labor_force_level','labor_force',4.0),('laus_employment_level','employment',5.0),('laus_unemployment_rate_level','laus_unemployment_rate',6.0)]:
  rows.append({'geo_id':'district_of_columbia_dc__county','date':d,'canonical_metric_key':k,'feature_key':f,'raw_feature_value':i*m+10})
a=normalize_features(pd.DataFrame(rows));b=score_metrics(a);c=align_metric_scores_asof(b);d=score_dimensions(c);e=score_axes(d);f=build_coordinates(e);g=assign_geometry(f);h=assign_regimes(g)
for name,frame in zip(['normalized','metrics','aligned','dimensions','axes','coordinates','geometry','regimes'],[a,b,c,d,e,f,g,h]):
 print(name,len(frame),hashlib.sha256(frame.to_csv(index=False).encode()).hexdigest())
