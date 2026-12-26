# DataMaps

Map data for the [ICARUS Wiki](https://icarus.wiki.gg), built from the game files after each game update.

## How it works

1. The workflow "Process Icarus Data" in `IcarusWiki/Data` runs two scripts for each of the game's map paks:
   `extract_plant_map_partials.py` (plants) and `extract_resource_partials.py` (veins, exotic deposits, oil and enzyme geysers).
2. `build_map_data.py` combines their results into `generated/`, and the workflow commits them here.
3. The workflow "Publish Map Data" in this repo checks the files against the live wiki and saves them with the organization's bot.
   It starts by itself when a commit changes `generated/`. You can also start it by hand, for example as a dry run.

The maps' background, settings, caves and other hand-made markers live on the wiki, not here.

## Who edits which wiki page

| Page | Edited by |
|---|---|
| `Map:<Name>/Data`, `Map:<Name>/Plants/Data` | Only the bot. If a person edits one, publishing stops and names them. |
| `Map:<Name>`, `Map:<Name>/Plants` | Editors. These pages include the data page with `"include": ["Map:<Name>/Data"]`. |

Settings on the map page win over the data page. To rename a group or change its icon, add only that setting there:
`"groups": { "DOVs": { "icon": "Other icon.png" } }`. Editors can also add their own markers. They need IDs that the data page
doesn't use, best in a group of their own.

## Changing what the maps show

Everything is in `mapData/config.json`; the scripts hold no choices. A change reaches the wiki only after the next build: run
"Process Icarus Data" in `IcarusWiki/Data` or `build_local.py` (see below), then publish.

- **Names, icons, texts of resources**: `groups`. A game object that fits no group stops the build, so a new resource is noticed.
- **Leave out a plant on the four big maps**: `without_plants_on_big_maps`.
- **Leave out one plant marker**: `without_plant_markers` of the map. The build warns if the marker is gone.
- **Plant group and link**: `plants`. A group must be the plant's page name with underscores, because the wiki's `Template:Plant Maps`
  filters by it. Without an entry, the plant's own ID is used.

`mapData/marker-ids.json` stores which game object has which marker ID, so links to a marker keep working. The build adds new objects, and
passes an ID on if the game renames an object without moving it.
Don't edit or delete entries.

## When publishing stops

Nothing is published if one check fails. The run lists the reasons:

- **A group would lose more than 5% and more than 2 markers, or disappear.** For resources, a marker also counts as lost if its ID
  changes or it moves more than 1,000 units. Compare the commit in `generated/` with the game. If the loss
  is real, start the workflow by hand with `dry_run` off and `allow_large_change` on. If not, a pak was probably read wrongly.
- **A person edited a data page.** Move their change to the map page or to `config.json`, then undo the edit on the data page.
  Publishing goes on once the page holds the bot's last version again.
- **An ID is used twice, a page is too large, or a page is missing.** The message names it.

If a run fails while saving, start it again. It saves the remaining pages and clears all map caches.

**To undo the generated markers on a map**, restore the version of the map page from before `include` was added.

## Working locally

```
python -m pytest tests
python consumerScripts/build_local.py --paks-dir "<Steam>/Icarus/Icarus/Content/Paks" --work-dir <empty folder>
python wikiScripts/publish_map_data.py --dry-run
```

`build_local.py` needs `tools/Ue4Export/Ue4Export.exe` and a checkout of `IcarusWiki/Data` next to this repo. It only reads the game folder.
Don't edit `generated/` by hand.

## How plants are read

- A map consists of a main level, heightmap levels, generated levels and developer levels, listed in `D_WorldData.json`. Plants are in all
  of them, so all must be exported.
- Most plants are foliage. `D_FLODDescriptions.json` tells which foliage is a harvestable plant, and `PLANT_GROUPS` in
  `map_plants_common.py` maps that to a plant group. `MANUAL_FOLIAGE_GROUPS` holds the exceptions.
- Foliage positions are either in the exported JSON or only in the binary `.uexp` file. The script reads both. Tomato crops are single
  meshes instead of foliage.
- Nearby plants become one marker, with at most 20 plants each. The distance depends on the map's size.
- "Unmapped plant-like foliage" in the log is harvestable foliage without a group, for example bushes that only give fiber.

The plants of all other outposts, such as Tecton and Everbark, are read too, but not published. To add one, give it an entry under `maps`
in `config.json`, and create its map page on the wiki first.
