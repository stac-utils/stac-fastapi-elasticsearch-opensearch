"""Quick look at a file produced by ``?f=`` export (parquet / fgb / ndjson).

Requires geopandas (plus pyarrow for parquet and pyogrio/fiona for fgb):

    uv run --with "geopandas,pyarrow,pyogrio" python scripts/inspect_export.py test.parquet
    python scripts/inspect_export.py items.ndjson --head 3
"""

import json
import os
import sys

import click


def _load(path: str):
    try:
        import geopandas as gpd
    except ImportError:
        click.secho(
            "geopandas is required. Run with uv:\n"
            '  uv run --with "geopandas,pyarrow,pyogrio" '
            f"python scripts/inspect_export.py {path}",
            fg="red",
            err=True,
        )
        raise click.Abort()

    lower = path.lower()
    if lower.endswith(".parquet"):
        return gpd.read_parquet(path)
    if lower.endswith((".fgb", ".flatgeobuf")):
        return gpd.read_file(path)
    if lower.endswith((".ndjson", ".jsonl")):
        with open(path) as f:
            features = [json.loads(line) for line in f if line.strip()]
        gdf = gpd.GeoDataFrame.from_features(features)
        # from_features flattens properties but drops feature-level root keys.
        for key in ("id", "collection", "type", "stac_version"):
            if key not in gdf.columns:
                gdf[key] = [feat.get(key) for feat in features]
        # STAC geometries are WGS84/CRS84 by definition.
        return gdf if gdf.crs else gdf.set_crs("OGC:CRS84")
    click.secho(
        f"Unrecognized extension on {path} " "(expected .parquet, .fgb or .ndjson)",
        fg="red",
        err=True,
    )
    raise click.Abort()


# Nested STAC columns that drown a table preview; --full shows everything.
_BULKY_COLUMNS = {"properties", "assets", "links", "stac_extensions", "bbox"}


@click.command()
@click.argument("path", type=click.Path(exists=True, dir_okay=False))
@click.option("-n", "--head", default=5, show_default=True, help="Rows to print.")
@click.option(
    "--columns", "show_columns", is_flag=True, help="List columns and dtypes only."
)
@click.option(
    "--full",
    is_flag=True,
    help="Print all rows and include the nested properties/assets/links columns.",
)
def inspect_export(path: str, head: int, show_columns: bool, full: bool) -> None:
    """Print a summary and sample rows of an exported STAC item file."""
    gdf = _load(path)

    size = os.path.getsize(path)
    click.echo(f"{path} ({size / 1024:.0f} KiB)")
    click.echo(f"rows: {len(gdf)}  columns: {len(gdf.columns)}")
    click.echo(f"CRS: {gdf.crs}")

    if hasattr(gdf, "geometry"):
        counts = gdf.geometry.geom_type.value_counts()
        click.echo("geometry: " + ", ".join(f"{k} x{v}" for k, v in counts.items()))
        click.echo(
            "total bounds: " + str([round(float(v), 4) for v in gdf.total_bounds])
        )
    else:
        click.echo("geometry: no active geometry column")

    click.echo("\ncolumns:")
    for name, dtype in gdf.dtypes.items():
        click.echo(f"  {name}: {dtype}")

    if show_columns:
        return

    view = gdf if full else gdf.drop(columns=_BULKY_COLUMNS & set(gdf.columns))
    click.echo("")
    with pd_option_context():
        click.echo(view.to_string() if full else view.head(head).to_string())


def pd_option_context():
    """Widen pandas display so wide STAC frames stay readable."""
    import pandas as pd

    return pd.option_context(
        "display.max_columns", 40, "display.width", 250, "display.max_colwidth", 60
    )


if __name__ == "__main__":
    sys.exit(inspect_export())
