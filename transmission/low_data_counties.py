#%%### Imports
import os
import sys
import numpy as np
import pandas as pd
from tqdm import tqdm
import geopandas as gpd
import matplotlib as mpl
import matplotlib.pyplot as plt
## Local imports
sys.path.append(os.path.expanduser('~/github/ReEDS'))
import reeds

## https://github.nrel.gov/cobika/DLR
dlrpath = os.path.expanduser('~/github/DLR')
sys.path.append(dlrpath)
import dlr.helpers

#%% Shared data
dfcounty = gpd.read_file(
    os.path.join(reeds.io.reeds_path, 'inputs', 'shapefiles', 'US_county_2022'),
).set_index('FIPS').drop(columns=['rb'], errors='ignore')

dfmap = reeds.io.get_dfmap()


#%%### Counties with no NARIS transmission

#%%### Counties with no HIFLD transmission
dfhifld = dlr.helpers.get_lines(
    min_kv=0, max_miles=np.inf,
    remove_dc=False, remove_underground=False,
)

#%% Any overlap
### Group HIFLD by voltage
voltage_counts = dfhifld.VOLTAGE.value_counts()
dfhifld['voltage_rounded'] = dfhifld.rep_voltage.astype(int).astype(str)
dfhifld.loc[dfhifld.VOLTAGE < 69, 'voltage_rounded'] = '<69'
print(dfhifld.voltage_rounded.value_counts())

dfhifld_voltage = dfhifld.dissolve('voltage_rounded').loc[
    ['<69', '69', '115', '230', '345', '500', '765']
].copy()

colors = reeds.plots.rainbowmapper(dfhifld_voltage.index.tolist())

#%% Take a look
lw = {
    '<69': 0.1,
    '69': 0.25,
    '115': 0.5,
    '230': 1,
    '345': 1.5,
    '500': 2,
    '765': 3,
}
plt.close()
f,ax = plt.subplots(figsize=(12,9))
dfmap['st'].plot(ax=ax, facecolor='none', edgecolor='k', lw=0.4, zorder=1e7)
ax.set_xlim(*ax.get_xlim())
ax.set_ylim(*ax.get_ylim())
for kv in lw:
    dfhifld_voltage.loc[[kv]].plot(
        ax=ax, color=colors[kv], lw=lw[kv], label=kv,
    )
handles = [
    mpl.patches.Patch(facecolor=color, label=key)
    for key, color in colors.items()
]
ax.legend(
    handles=handles, loc='lower right', bbox_to_anchor=(0.95, 0.05),
    fontsize='large', frameon=False,
    handletextpad=0.3, handlelength=0.7,
    title='kV', title_fontsize='large',
)
ax.axis('off')
plt.savefig(os.path.expanduser(f"~/Desktop/HIFLD-{','.join(lw.keys())}"))
plt.show()


#%% Get overlap between voltage groups and counties
county_voltage = {}
for kv, row in tqdm(dfhifld_voltage.iterrows(), total=len(dfhifld_voltage)):
    county_voltage[kv] = (~dfcounty.intersection(row.geometry).is_empty).astype(int)

county_voltage = pd.concat(county_voltage, axis=1)

#%%
highest_voltage = county_voltage.replace(0,np.nan).copy()
highest_voltage = highest_voltage.apply(
    lambda row: row.dropna().index[-1] if row.sum() else 'none', axis=1
)

highest_voltage.value_counts()

#%% Only counties with missing data
plt.close()
f,ax = plt.subplots(figsize=(12,9))
dfcounty.loc[highest_voltage.loc[highest_voltage=='none'].index].plot(
    ax=ax, facecolor='C3', edgecolor='w', lw=0.4,
)
dfcounty.plot(ax=ax, facecolor='none', edgecolor='C7', lw=0.05, zorder=1e6)
dfmap['st'].plot(ax=ax, facecolor='none', edgecolor='k', lw=0.4, zorder=1e7)
ax.axis('off')
plt.show()

#%% Colored by highest-voltage line
plt.close()
f,ax = plt.subplots(figsize=(12,9))
for kv, color in colors.items():
    dfcounty.loc[highest_voltage.loc[highest_voltage==kv].index].plot(
        ax=ax, facecolor=color, edgecolor='w', lw=0.4,
    )
dfcounty.plot(ax=ax, facecolor='none', edgecolor='C7', lw=0.05, zorder=1e6)
dfmap['st'].plot(ax=ax, facecolor='none', edgecolor='k', lw=0.4, zorder=1e7)
handles = [
    mpl.patches.Patch(facecolor=color, label=key, edgecolor='C7' if color=='w' else 'none')
    for key, color in {**{'none':'w'}, **colors}.items()
]
ax.legend(
    handles=handles, loc='lower right', bbox_to_anchor=(0.95, 0.05),
    fontsize='large', frameon=False,
    handletextpad=0.3, handlelength=0.7,
    title='Max kV', title_fontsize='large',
)
ax.axis('off')
plt.show()


#%%### Counties with no OSM transmisssion
