import revolution from './american-revolution.mjs';
import persianWars from './greco-persian-wars.mjs';
import frontiers from './frontier-studies.mjs';
import americas from './andean-mexican-studies.mjs';

export const campaignTopics = Object.freeze({
  'american-revolution': 'American Revolution',
  'greco-persian-wars': 'Greco-Persian Wars',
  'mediterranean-crossroads': 'Punic Mediterranean',
  'northern-seas': 'Danelaw Britain',
  'silk-frontier': 'Han Silk Road',
  'andean-passes': 'Andean Kingdoms',
  'valley-of-lakes': 'Valley of Mexico'
});

function hash(text) {
  let value = 2166136261;
  for (const character of text) value = Math.imul(value ^ character.codePointAt(0), 16777619);
  return value >>> 0;
}

function expand(group) {
  const {board, nation, places, tier = 'standard', type = 'choice'} = group;
  const source = {title: group.source[0], url: group.source[1]};
  const alternatives = [...new Set(group.options ?? group.rows.map(row => row[1]))];
  return group.rows.map(([prompt, answer, explanation, wrong]) => {
    const id = 'campaign:' + board + ':' + hash(prompt).toString(36);
    let labels, correctSlots;
    if (type === 'timeline') {
      labels = answer;
      correctSlots = labels.map((_, index) => index);
    } else {
      const distractors = wrong ?? alternatives.filter(label => label !== answer)
        .sort((a, b) => hash(id + a) - hash(id + b)).slice(0, 3);
      labels = [answer, ...distractors];
      correctSlots = [0];
    }
    return {
      id, factIds: [id], board, nation, places, topic: campaignTopics[board], type,
      difficulty: tier, prompt, labels, correctSlots, explanation, source, sources: [source]
    };
  });
}

export const campaignQuestions = [...revolution, ...persianWars, ...frontiers, ...americas].flatMap(expand);
