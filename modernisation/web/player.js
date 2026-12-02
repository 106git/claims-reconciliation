'use strict';
const film=document.getElementById('film');
const chapters=[...document.querySelectorAll('[data-time]')];
chapters.forEach(button=>button.addEventListener('click',()=>{film.currentTime=Number(button.dataset.time);film.play().catch(()=>{});}));
film.addEventListener('timeupdate',()=>{const current=chapters.filter(b=>Number(b.dataset.time)<=film.currentTime).at(-1);chapters.forEach(b=>b.setAttribute('aria-current',String(b===current)));});
