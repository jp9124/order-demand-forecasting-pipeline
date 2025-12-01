import os
import pandas as pd

df = pd.read_csv("orders.csv.csv")
root = "../part1/data/raw"
os.makedirs(root, exist_ok=True)

# For all dow
for dow in range(7):
    dow_df = df[df["order_dow"] == dow]

    # Make directory
    dow_folder = os.path.join(root, str(dow))
    os.makedirs(dow_folder, exist_ok=True)

    # Make file
    output_file = os.path.join(dow_folder, f"orders_{dow}.csv")

    # Write csv
    dow_df.to_csv(output_file, index=False)