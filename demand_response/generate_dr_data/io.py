#%%
import pandas as pd
import numpy as np
import h5py
import os
import re
from pathlib import Path
from pandas.api.types import is_float_dtype

#%%
def write_profile_to_h5(df, filename, outfolder, compression_opts=4):
    """Writes dataframe to h5py file format used by ReEDS. Used in ReEDS and hourlize

    This function takes a pandas dataframe and saves to a h5py file. Data is saved to h5 file as follows:
        - the data itself is saved to a dataset named "data"
        - column names are saved to a dataset named "columns"
        - the index of the data is saved to a dataset named "index"; in the case of a multindex,
          each index is saved to a separate dataset with the format "index_{index order}"
        - the names of the index (or multindex) are saved to a dataset named "index_names"

    Parameters
    ----------
    df
        pandas dataframe to save to h5
    filename
        Name of h5 file
    outfolder
        Path to folder to save the file (in ReEDS this is usually the inputs_case folder)

    Returns
    -------
    None
    """
    # Ensure output directory exists
    outfolder = os.path.abspath(outfolder)
    os.makedirs(outfolder, exist_ok=True)
    outfile = os.path.join(outfolder, f"{filename}.h5")
    with h5py.File(outfile, 'w') as f:
        # save index or multi-index in the format 'index_{index order}')
        for i in range(df.index.nlevels):
            # get values for specified index level
            indexvals = df.index.get_level_values(i)
            # save index
            if isinstance(indexvals[0], bytes):
                # if already formatted as bytes keep that way
                f.create_dataset(f'index_{i}', data=indexvals, dtype='S30')
            elif indexvals.name in ['datetime', 'timestamp']:
                # if we have a formatted datetime index that isn't bytes, save as such
                timeindex = (
                    indexvals.to_series().apply(lambda x: x.isoformat()).reset_index(drop=True)
                )
                f.create_dataset(f'index_{i}', data=timeindex.str.encode('utf-8'), dtype='S30')
            elif pd.api.types.is_string_dtype(indexvals.dtype):
                f.create_dataset(f'index_{i}', data=indexvals, dtype=f'S{indexvals.map(len).max()}')
            else:
                # Other indices can be saved using their data type
                f.create_dataset(f'index_{i}', data=indexvals, dtype=indexvals.dtype)

        # save index and column names
        index_names = pd.Index(df.index.names)
        if len(index_names):
            f.create_dataset(
                'index_names', data=index_names, dtype=f'S{index_names.map(len).max()}'
            )

        column_names = pd.Index(df.columns.names)
        if len(column_names) and not all([i is None for i in column_names]):
            f.create_dataset(
                'column_names',
                data=column_names.map(lambda x: {None:''}.get(x,x)),
                dtype=f'S{column_names.map(len).max()}',
            )

        # save column names as string type
        if len(df.columns):
            f.create_dataset('columns', data=df.columns, dtype=f'S{df.columns.map(len).max()}')

        # save data if it exists
        if df.empty:
            pass
        elif len(df.dtypes.unique()) == 1:
            dtype = df.dtypes.unique()[0]
            f.create_dataset(
                'data',
                data=df.values,
                dtype=dtype,
                compression='gzip',
                compression_opts=compression_opts,
            )
        else:
            types = df.dtypes.unique()
            print(df)
            raise ValueError(f"{outfile} can only contain one datatype but it contains {types}")

        return df


def read_hierarchy(hierarchy_path, default=None, column='st'):
    """Read regions from hierarchy.csv file.

    Parameters
    ----------
    hierarchy_path : str or None
        Path to hierarchy.csv file
    default : list, optional
        Default regions to use if file not found
    column : str
        Column name to read regions from (default: 'st' for states)

    Returns
    -------
    list
        List of unique region identifiers from specified column
    """
    if hierarchy_path and os.path.exists(hierarchy_path):
        df = pd.read_csv(hierarchy_path)
        if column in df.columns:
            return sorted(df[column].unique().tolist())
    return default or []


def read_file(filename, parse_timestamps=True):
    """Return dataframe object of input file for multiple file formats.

    This function read multiple file formats for h5 file sand returns a dataframe from the file.

    Parameters
    ----------
    filename
        File path to read

    Returns
    -------
    pd.DataFrame
        Pandas dataframe of the file

    Raises
    ------
    FileNotFoundError
        If the file does not exists
    """
    if isinstance(filename, str):
        filename = Path(filename)

    if not filename.exists():
        raise FileNotFoundError(f"Mandatory file {filename} does not exist.")

    # We have two cases, either the data is contained as a single dataframe or we have multiple
    # datasets that composes the h5 file. For a single dataset we use pandas (since it is the most
    # convenient) and h5py for the custom h5 file.
    try:
        df = read_h5py_file(filename)
    except TypeError:
        df = pd.read_hdf(filename)

    # parse timestamps if specified and if there is a datetime index
    if (
        parse_timestamps
        and ('datetime' in df.index.names)
        and not isinstance(df.index, pd.DatetimeIndex)
    ):
        df = parse_h5_timestamps(df)

    # All values being NaN indicates that the region filtering in copy_files.py removed all
    # data, leaving an empty dataframe.
    # Return an empty dataframe with the original file's index if all values are NaN
    if all(df.isnull().all()):
        df = df.drop(columns=df.columns)
        return df

    # NOTE: Some files are saved as float16, so we cast to float32 to prevent issues with
    # large/small numbers
    numeric_cols = [c for c in df if is_float_dtype(df[c].dtype)]
    df = df.astype({column: np.float32 for column in numeric_cols})

    return df


def parse_h5_timestamps(df):
    """
    Parse a dataframe's "datetime" index into pandas timestamps
    """
    try:
        index = df.index.get_level_values('datetime')
    except KeyError:
        index = df.index
    unique_indices = index.unique()
    dtype = index.dtype

    if pd.api.types.is_datetime64_any_dtype(dtype):
        index2datetime = {}
    elif isinstance(index[0], bytes):
        index2datetime = dict(zip(
            unique_indices,
            pd.to_datetime(unique_indices.str.decode('utf-8'), format='ISO8601')
        ))
    elif pd.api.types.is_string_dtype(dtype):
        index2datetime = dict(zip(
            unique_indices,
            pd.to_datetime(unique_indices, format='ISO8601')
        ))
    else:
        raise TypeError(f'Unsupported index type: {dtype}')

    if len(index2datetime):
        df['datetime'] = df.index.get_level_values('datetime').map(index2datetime)

    # Convert timezone format from 'UTC-[number]:00' to
    # 'Etc/GMT+[number]' for consistency with broader codebase
    tz_in = list(index2datetime.values())[0].strftime('%Z')
    if tz_in == 'UTC':
        pass
    elif 'UTC' in tz_in:
        utc_offset = int(tz_in.split('UTC')[1].split(':')[0])
        tz_out = f"Etc/GMT{-utc_offset:+}"
        df['datetime'] = df['datetime'].dt.tz_convert(tz_out)
    else:
        pass

    if isinstance(df.index, pd.MultiIndex):
        df = df.droplevel('datetime').set_index('datetime', append=True)
    else:
        df = df.set_index('datetime')

    return df


def read_h5py_file(filename):
    """Return dataframe object for a h5py file.

    This function returns a pandas dataframe of a h5py file. If the file has multiple dataset on it
    means it has yearly index.

    Parameters
    ----------
    filename
        File path to read

    Returns
    -------
    pd.DataFrame
        Pandas dataframe of the file
    """

    valid_data_keys = ["data", "cf", "load", "evload"]

    with h5py.File(filename, "r") as f:
        # Identify keys in h5 file and check for overlap with valid key set
        keys = list(f.keys())
        datakey = list(set(keys).intersection(valid_data_keys))

        # Adding safety check to validate that it only returns one key
        assert len(datakey) <= 1, f"Multiple keys={datakey} found for {filename}"
        datakey = datakey[0] if datakey else None

        if datakey in keys:
            # load data
            df = pd.DataFrame(f[datakey][:])
        else:
            df = pd.DataFrame()

        # add columns to data if supplied
        if 'columns' in keys:
            df.columns = (
                pd.Series(f["columns"])
                .map(lambda x: x if isinstance(x, str) else x.decode("utf-8"))
                .values
            )

        # add any index values
        idx_cols = [c for c in keys if re.match('index_[0-9]', c)]
        if len(idx_cols) > 0:
            idx_cols.sort()
            for idx_col in idx_cols:
                df[idx_col] = pd.Series(f[idx_col]).values
                if str(df[idx_col].dtype).startswith('|S'):
                    df[idx_col] = df[idx_col].str.decode('utf-8')
            df = df.set_index(idx_cols)

        # add index and column names if supplied
        if 'index_names' in keys:
            df.index.names = (
                pd.Series(f["index_names"])
                .map(lambda x: x if isinstance(x, str) else x.decode("utf-8"))
                .values
            )
        if 'column_names' in keys:
            df.columns.names = (
                pd.Series(f["column_names"])
                .map(lambda x: x if isinstance(x, str) else x.decode("utf-8"))
                .values
            )

    return df
# %%
