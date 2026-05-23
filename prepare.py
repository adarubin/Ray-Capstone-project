import pandas as pd
import os

# Configuration paths
DATA_DIR = "data"
OUTPUT_DIR = "data/prepared_assets"
os.makedirs(OUTPUT_DIR, exist_ok=True)

def prepare_assets():
    print("--- Loading data ---")

    # Load datasets
    ref_df = pd.read_parquet(os.path.join(DATA_DIR, "green_tripdata_2026-02.parquet"))
    replay_df = pd.read_parquet(os.path.join(DATA_DIR, "green_tripdata_2026-03.parquet"))

    # Convert pickup time to datetime
    ref_df['pickup_datetime'] = pd.to_datetime(ref_df['lpep_pickup_datetime'])
    replay_df['pickup_datetime'] = pd.to_datetime(replay_df['lpep_pickup_datetime'])

    # ---------------------------------------------------
    # Step 0: Validation - Adjacent Months Check & Clean
    # ---------------------------------------------------
    # Find the dominant month and year in each dataset
    ref_month = ref_df['pickup_datetime'].dt.month.mode()[0]
    ref_year = ref_df['pickup_datetime'].dt.year.mode()[0]
    rep_month = replay_df['pickup_datetime'].dt.month.mode()[0]
    rep_year = replay_df['pickup_datetime'].dt.year.mode()[0]

    print(f"Validating files: Reference is {ref_month}/{ref_year}, Replay is {rep_month}/{rep_year}")
    
    # Verify that these are adjacent months
    if ref_year == rep_year:
        assert rep_month - ref_month == 1, "Files are not adjacent months!"
    else:
        assert rep_year - ref_year == 1 and ref_month == 12 and rep_month == 1, "Files are not adjacent months!"
    print("V Validation passed: Files are adjacent months.")

    # Clean stray rows: keep ONLY the target month/year in each dataframe
    # This fixes the issue where stray Feb trips leak into the Mar replay table
    ref_df = ref_df[(ref_df['pickup_datetime'].dt.month == ref_month) & 
                    (ref_df['pickup_datetime'].dt.year == ref_year)]
    
    replay_df = replay_df[(replay_df['pickup_datetime'].dt.month == rep_month) & 
                          (replay_df['pickup_datetime'].dt.year == rep_year)]

    # ---------------------------------------------------
    # Step 1: Select top N active zones (Deterministic)
    # ---------------------------------------------------
    n_zones = 20

    # Sort values and index to guarantee deterministic selection
    top_zones = (
        ref_df['PULocationID']
        .value_counts()
        .sort_values(ascending=False)
        .nlargest(n_zones)
        .index
        .sort_values() # Secondary sort by zone ID for strict determinism
        .tolist()
    )

    # Filter both datasets to keep only the active zones
    ref_df = ref_df[ref_df['PULocationID'].isin(top_zones)]
    replay_df = replay_df[replay_df['PULocationID'].isin(top_zones)]

    # ---------------------------------------------------
    # Step 2: Create 15-minute ticks
    # ---------------------------------------------------
    ref_df['tick'] = ref_df['pickup_datetime'].dt.floor('15min')
    replay_df['tick'] = replay_df['pickup_datetime'].dt.floor('15min')

    # ---------------------------------------------------
    # Step 3: Aggregate demand per tick
    # ---------------------------------------------------
    ref_ticks = (
        ref_df
        .groupby(['PULocationID', 'tick'])
        .size()
        .reset_index(name='demand')
    )

    replay_table = (
        replay_df
        .groupby(['PULocationID', 'tick'])
        .size()
        .reset_index(name='actual_demand')
    )

    # ---------------------------------------------------
    # Step 4: COMPLETE TIME GRID (Replay)
    # ---------------------------------------------------
    # Generate a continuous 15-minute grid from the start to the end of the replay month
    all_ticks = pd.date_range(
        replay_table['tick'].min(),
        replay_table['tick'].max(),
        freq='15min'
    )

    full_index = pd.MultiIndex.from_product(
        [top_zones, all_ticks],
        names=['PULocationID', 'tick']
    )

    # Reindex to fill missing intervals with 0 demand
    replay_table = (
        replay_table
        .set_index(['PULocationID', 'tick'])
        .reindex(full_index, fill_value=0)
        .reset_index()
    )

    # ---------------------------------------------------
    # Step 5: Build baseline with 0-fill for missing hours
    # ---------------------------------------------------
    ref_ticks['day_of_week'] = ref_ticks['tick'].dt.dayofweek
    ref_ticks['hour'] = ref_ticks['tick'].dt.hour

    baseline = (
        ref_ticks
        .groupby(['PULocationID', 'day_of_week', 'hour'])['demand']
        .mean()
        .reset_index(name='avg_demand')
    )

    # Create a full grid for the baseline (20 zones * 7 days * 24 hours)
    days = list(range(7))
    hours = list(range(24))
    baseline_full_index = pd.MultiIndex.from_product(
        [top_zones, days, hours],
        names=['PULocationID', 'day_of_week', 'hour']
    )

    # Fill 0 for any day/hour combinations that had absolutely zero trips
    baseline = (
        baseline
        .set_index(['PULocationID', 'day_of_week', 'hour'])
        .reindex(baseline_full_index, fill_value=0)
        .reset_index()
    )

    # ---------------------------------------------------
    # Step 6: Validation check (Cross-check sample window)
    # ---------------------------------------------------
    # Select a random tick from the replay data to test
    sample_tick = replay_table['tick'].sample(1, random_state=42).iloc[0]
    
    # 1. Direct grouped reference calculation on raw data
    raw_counts = replay_df[replay_df['tick'] == sample_tick].groupby('PULocationID').size()
    
    # 2. Extract the prepared data for the same tick
    prepared_counts = replay_table[replay_table['tick'] == sample_tick].set_index('PULocationID')['actual_demand']
    
    # 3. Cross-check: Ensure raw counts exactly match prepared counts for all top zones
    for zone in top_zones:
        raw_val = raw_counts.get(zone, 0)
        prep_val = prepared_counts.get(zone, 0)
        assert raw_val == prep_val, f"Validation Failed for zone {zone}: raw={raw_val}, prep={prep_val}"
        
    print(f"V Validation passed: Prepared replay counts match raw grouped data for tick {sample_tick}")

    # ---------------------------------------------------
    # Step 7: Save outputs
    # ---------------------------------------------------
    baseline.to_csv(os.path.join(OUTPUT_DIR, "baseline.csv"), index=False)
    replay_table.to_csv(os.path.join(OUTPUT_DIR, "replay.csv"), index=False)

    pd.DataFrame({"zone_id": top_zones}).to_csv(
        os.path.join(OUTPUT_DIR, "zones.csv"), index=False
    )

    print(f"--- Assets saved to {OUTPUT_DIR} ---")

if __name__ == "__main__":
    prepare_assets()