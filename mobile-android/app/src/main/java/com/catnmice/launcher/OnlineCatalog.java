package com.catnmice.launcher;

import android.content.res.AssetManager;
import android.net.Uri;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Combines installable editions with direct web editions into one title per game. */
final class OnlineCatalog {
    static final class Edition {
        final String id, title, description, url, controls;

        Edition(JSONObject source) throws JSONException {
            id = source.getString("id");
            title = source.getString("title");
            description = source.optString("description");
            url = source.getString("url");
            controls = source.optString("controls");
        }
    }

    static final class Listing {
        final String title;
        final GameStore.Game pack;
        final int installedVersion;
        final boolean bundled;
        Edition online;

        Listing(GameStore.Game pack, int installedVersion, boolean bundled, Edition online) {
            this.pack = pack;
            this.installedVersion = installedVersion;
            this.bundled = bundled;
            this.online = online;
            title = pack != null ? pack.title : online.title;
        }

        boolean matches(String query) {
            String description = pack != null ? pack.description : online.description;
            String terms = title + " " + description;
            if (online != null) terms += " " + online.title + " " + online.controls;
            return terms.toLowerCase(Locale.ROOT).contains(query);
        }
    }

    private static JSONArray readRows(AssetManager assets, String file) throws IOException, JSONException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(assets.open(file), StandardCharsets.UTF_8))) {
            StringBuilder json = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) json.append(line);
            return new JSONObject(json.toString()).getJSONArray("games");
        }
    }

    static Map<String, String> bundledChecksums(AssetManager assets) throws IOException {
        String[] names = assets.list("packs");
        Set<String> archives = names == null ? Collections.emptySet() : new HashSet<>(Arrays.asList(names));
        Map<String, String> bundled = new HashMap<>();
        try {
            JSONArray rows = readRows(assets, "catalog.json");
            for (int i = 0; i < rows.length(); i++) {
                JSONObject row = rows.getJSONObject(i);
                String id = row.getString("id");
                if (archives.contains(id + ".zip")) bundled.put(id, row.getString("sha256"));
            }
            return bundled;
        } catch (JSONException malformed) {
            throw new IOException("The offline game index could not be read.", malformed);
        }
    }

    static List<Edition> read(AssetManager assets) throws IOException {
        try {
            JSONArray rows = readRows(assets, "catalog-online.json");
            List<Edition> editions = new ArrayList<>();
            for (int i = 0; i < rows.length(); i++) {
                Edition edition = new Edition(rows.getJSONObject(i));
                Uri uri = Uri.parse(edition.url);
                if (!"https".equalsIgnoreCase(uri.getScheme()) || !GameActivity.validNetworkUrl(uri)) {
                    throw new IOException("Invalid online game address for " + edition.title);
                }
                editions.add(edition);
            }
            return editions;
        } catch (JSONException malformed) {
            throw new IOException("The online game index could not be read.", malformed);
        }
    }
    private static String key(String value) {
        return value.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]", "");
    }

    static List<Listing> merge(List<GameStore.Game> packs, Map<String, Integer> versions,
                               Map<String, String> bundled, List<Edition> editions) {
        List<Listing> listings = new ArrayList<>();
        Map<String, Listing> byId = new HashMap<>();
        Map<String, Listing> byTitle = new HashMap<>();
        for (GameStore.Game game : packs) {
            Listing listing = new Listing(game, versions.getOrDefault(game.id, 0), game.sha256.equals(bundled.get(game.id)), null);
            listings.add(listing);
            byId.put(key(game.id), listing);
            byTitle.put(key(game.title), listing);
        }
        for (Edition edition : editions) {
            Listing listing = byId.get(key(edition.id));
            if (listing == null) listing = byTitle.get(key(edition.title));
            if (listing == null) {
                listing = new Listing(null, 0, false, edition);
                listings.add(listing);
            } else if (listing.online == null) {
                listing.online = edition;
            }
            byId.put(key(edition.id), listing);
            byTitle.put(key(edition.title), listing);
        }
        // Retain the pack order (including the phone-hosted game at the front).
        // Web-only titles follow in alphabetical order.
        Collections.sort(listings, (a, b) -> {
            if ((a.pack == null) != (b.pack == null)) return a.pack != null ? -1 : 1;
            return a.pack == null ? String.CASE_INSENSITIVE_ORDER.compare(a.title, b.title) : 0;
        });
        return listings;
    }
}
