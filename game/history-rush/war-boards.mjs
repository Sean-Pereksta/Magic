// Historical campaign districts span multiple years. Each starts with one seat and two connected holdings.
export const warBoards = [
  {
    "id": "greco-persian-wars",
    "name": "Across the Aegean",
    "theme": "aegean",
    "feature": "straits",
    "era": "499–479 BCE",
    "chapterId": "aegean-campaigns",
    "chapterName": "Revolt and invasion",
    "topic": "Greco-Persian Wars",
    "description": "Follow the invasion road through Thermopylae or launch ships across the Aegean. Island landings connect the mainland, the Ionian cities and the Persian road to Sardis.",
    "summary": "The Ionian Revolt drew Athens and Eretria into conflict with Persia. During the later invasion Athens and Sparta fought in the same Greek coalition. The four playable districts combine sites from several campaigns. Their rival starting positions are a game convention.",
    "sourceUrl": "https://www.iranicaonline.org/articles/greece-i/",
    "palette": {
      "water": "#3f99a8",
      "deep": "#1d536e",
      "land": "#adad70",
      "high": "#b49e83",
      "light": "#f1da9f",
      "ink": "#443b31",
      "rim": "#a88454"
    },
    "nations": {
      "A": {
        "name": "Athens",
        "area": "Attica and the northern approaches",
        "color": "#477d9a",
        "crest": "Owl",
        "caption": "Athenian citizens, allied cities and the fleet"
      },
      "P": {
        "name": "Achaemenid Persia",
        "area": "Hellespont and Lydian roads",
        "color": "#964c74",
        "crest": "Royal Standard",
        "caption": "The royal invasion routes and the western satrapies"
      },
      "S": {
        "name": "Sparta",
        "area": "Peloponnesian approaches",
        "color": "#a4463e",
        "crest": "Shield",
        "caption": "Spartan land forces and their Peloponnesian allies"
      },
      "I": {
        "name": "Ionian Greeks",
        "area": "Ionian coast and islands",
        "color": "#b1973d",
        "crest": "Anchor",
        "caption": "Aegean cities linked by shipping and the Ionian Revolt"
      }
    },
    "layout": ["mp...hh", "cmh.h.h", "cpcp.pc", "hhc.hhc", "cph.hcp", "gp.hhmh"],
    "areaLayout": ["AA...PP", "AAA.P.P", "AAAA.PP", "SAA.IIP", "SSA.III", "SS.IIII"],
    "names": ["Tempe|Larisa|Sestos|Abydos", "Delphi|Thermopylae|Artemisium|Lemnos|Dardanus", "Thebes|Plataea|Marathon|Eretria|Hermus Valley|Sardis", "Corinth|Salamis|Athens|Chios|Ephesus|Royal Road", "Sparta|Tegea|Piraeus|Samos|Miletus|Maeander Plain", "Amyclae|Argos|Naxos|Lade|Mycale|Priene"],
    "seats": [
      ["c4", "b4", "c3"],
      ["g3", "f3", "g2"],
      ["a5", "b5", "a4"],
      ["f5", "f4", "g5"]
    ],
    "barriers": [
      ["a1", "a2", "ridge"],
      ["a3", "a4", "ridge"],
      ["b3", "b4", "ridge"],
      ["a2", "a3", "ridge"],
      ["g3", "g4", "river"],
      ["g5", "g6", "ridge"]
    ],
    "crossings": [
      ["b1", "b2", 7, "pass"],
      ["c2", "d3", 6, "sea"],
      ["f1", "g1", 7, "sea"],
      ["e2", "f1", 9, "sea"],
      ["c2", "e2", 10, "sea"],
      ["d3", "e4", 8, "sea"],
      ["c5", "d6", 8, "sea"],
      ["d6", "e6", 7, "sea"],
      ["e4", "f4", 6, "sea"],
      ["e5", "f6", 6, "sea"],
      ["e6", "f5", 4, "sea"],
      ["b4", "c4", 5, "sea"],
      ["b4", "c5", 4, "sea"],
      ["a4", "b4", 7, "sea"]
    ]
  },
  {
    "id": "american-revolution",
    "name": "Roads to Yorktown",
    "theme": "revolution",
    "feature": "atlantic",
    "era": "1775–1783",
    "chapterId": "war-of-independence",
    "chapterName": "The American War of Independence",
    "topic": "American Revolution",
    "description": "Cross the Delaware, hold the Hudson corridor or sail between Newport and the Chesapeake. Wooded passes and river crossings divide the approaches to the coast.",
    "summary": "Many Oneidas supported the American cause. France allied with the United States in 1778, and French and American forces fought together at Yorktown. Four independent starting districts make these allied and opposing perspectives playable across a compressed eastern theater.",
    "sourceUrl": "https://www.nps.gov/articles/the-oneida-nation-in-the-american-revolution.htm",
    "palette": {
      "water": "#4f8797",
      "deep": "#28465e",
      "land": "#8eaa73",
      "high": "#9a967b",
      "light": "#e5d7a1",
      "ink": "#3e473a",
      "rim": "#856349"
    },
    "nations": {
      "C": {
        "name": "Continental Army",
        "area": "Continental supply road",
        "color": "#446f92",
        "crest": "Stars",
        "caption": "The army fighting for American independence"
      },
      "B": {
        "name": "Great Britain",
        "area": "British garrisons and approaches",
        "color": "#ad534a",
        "crest": "Crown",
        "caption": "Royal troops, ports and coastal garrisons"
      },
      "F": {
        "name": "France",
        "area": "Franco-American expeditionary route",
        "color": "#6596a0",
        "crest": "Lily",
        "caption": "French expeditionary troops and naval bases"
      },
      "O": {
        "name": "Oneida Nation",
        "area": "Oneida homelands and frontier routes",
        "color": "#886a96",
        "crest": "Council Fire",
        "caption": "Oneida communities and their Mohawk Valley routes"
      }
    },
    "layout": ["hcfpfch", "fcrcrhh", "ffmm.hh", "pcchch.", "pcrchh.", "chhh..."],
    "areaLayout": ["OOOCCCB", "OOOCFFF", "OOCC.FF", "CCCCBB.", "CCCCBB.", "FFFF..."],
    "names": ["Oneida Lake|Fort Stanwix|Mohawk Valley|Saratoga|Bennington|Lexington|Boston", "Oriskany|Oneida Castle|Oneida Creek|Albany|Hartford|Providence|Narragansett Bay", "Susquehanna Forks|Wyoming Valley|Delaware Water Gap|West Point|Newport|Aquidneck Island", "Lancaster|Valley Forge|Philadelphia|Trenton|New York|Long Island", "Brandywine|Wilmington|Delaware River|Princeton|Staten Island|Sandy Hook", "Williamsburg|Yorktown|Gloucester Point|Chesapeake Bay"],
    "seats": [
      ["c4", "b4", "d4"],
      ["e4", "f4", "e5"],
      ["f3", "g3", "f2"],
      ["b2", "a2", "b1"]
    ],
    "barriers": [
      ["c1", "d1", "river"],
      ["b2", "b3", "ridge"],
      ["c3", "c4", "ridge"],
      ["d2", "d3", "river"],
      ["b5", "b6", "river"],
      ["c5", "c6", "river"]
    ],
    "crossings": [
      ["c2", "d2", 6, "ford"],
      ["d3", "e4", 6, "river"],
      ["c4", "c5", 6, "ford"],
      ["d4", "d5", 5, "ford"],
      ["e4", "e5", 6, "sea"],
      ["e4", "f4", 6, "sea"],
      ["f4", "f3", 7, "sea"],
      ["g1", "g2", 7, "sea"],
      ["f4", "f5", 6, "sea"],
      ["f5", "d6", 9, "sea"],
      ["b6", "c6", 5, "ford"],
      ["a5", "a6", 9, "trail"]
    ]
  }
];
