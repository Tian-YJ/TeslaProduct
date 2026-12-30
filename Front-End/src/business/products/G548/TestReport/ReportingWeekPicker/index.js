import { useEffect, useId, useMemo, useRef, useState } from 'react';
import styles from './style.module.css';

const weekdays = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
const dayFormat = new Intl.DateTimeFormat('en-US', { dateStyle: 'long', timeZone: 'UTC' });
const monthFormat = new Intl.DateTimeFormat('en-US', { month: 'long', year: 'numeric', timeZone: 'UTC' });
const dayMilliseconds = 86_400_000;
const visibleWeeks = 6;

function addDays(date, days) {
  return new Date(date.getTime() + days * dayMilliseconds);
}

function mondayOf(date) {
  return addDays(date, -((date.getUTCDay() + 6) % 7));
}

function firstIsoMonday(year) {
  return mondayOf(new Date(Date.UTC(year, 0, 4)));
}

function isoWeek(monday) {
  const year = addDays(monday, 3).getUTCFullYear();
  const number = 1 + (monday - firstIsoMonday(year)) / (7 * dayMilliseconds);
  return year + '-W' + String(number).padStart(2, '0');
}

function calendarDate(date) {
  return new Date(Date.UTC(date.getFullYear(), date.getMonth(), date.getDate()));
}

export function currentReportingWeek() {
  return isoWeek(mondayOf(calendarDate(new Date())));
}

function selectedMonday(value) {
  const match = /^(\d{4})-W(\d{2})$/.exec(value);
  if (!match) return null;
  const monday = addDays(firstIsoMonday(Number(match[1])), (Number(match[2]) - 1) * 7);
  return isoWeek(monday) === value ? monday : null;
}

function positionCalendar(anchor, panel) {
  const bounds = anchor.getBoundingClientRect();
  const { clientWidth, clientHeight } = document.documentElement;
  const spaceBelow = clientHeight - bounds.bottom;
  const above = panel.offsetHeight > spaceBelow && bounds.top > spaceBelow;
  panel.style.left = Math.max(8, Math.min(bounds.left, clientWidth - panel.offsetWidth - 8)) + 'px';
  panel.style.top = (above ? Math.max(8, bounds.top - panel.offsetHeight) : bounds.bottom) + 'px';
}

const shortMonthFormat = new Intl.DateTimeFormat('en-US', { month: 'short', timeZone: 'UTC' });

export function ReportingWeekPicker({ value, onChange }) {
  const input = useRef(null);
  const trigger = useRef(null);
  const calendar = useRef(null);
  const weekList = useRef(null);
  const id = useId();
  const [shownMonth, setShownMonth] = useState(null);
  const [choosingMonth, setChoosingMonth] = useState(false);
  const [firstVisibleWeek, setFirstVisibleWeek] = useState(null);
  const todayDate = calendarDate(new Date());
  const selected = selectedMonday(value);
  const month = shownMonth ?? selected ?? todayDate;
  const anchorYear = month.getUTCFullYear();
  const anchorMonth = month.getUTCMonth();
  const { weeks, anchorIndex } = useMemo(() => {
    const start = mondayOf(new Date(Date.UTC(anchorYear, anchorMonth - 12, 1)));
    const anchor = mondayOf(new Date(Date.UTC(anchorYear, anchorMonth, 1)));
    const end = new Date(Date.UTC(anchorYear, anchorMonth + 13, 1));
    const weeks = [];
    for (let monday = start; monday < end; monday = addDays(monday, 7)) {
      weeks.push(monday);
    }
    return { weeks, anchorIndex: (anchor - start) / (7 * dayMilliseconds) };
  }, [anchorYear, anchorMonth]);
  const visibleIndex = firstVisibleWeek ?? anchorIndex;
  const activeMonth = choosingMonth ? month : addDays(weeks[visibleIndex], 6);
  const year = activeMonth.getUTCFullYear();
  const monthIndex = activeMonth.getUTCMonth();

  useEffect(() => {
    const list = weekList.current;
    if (!list || !calendar.current.matches(':popover-open')) return;
    const rows = list.lastElementChild;
    list.scrollTop = rows.children[anchorIndex].offsetTop;
  }, [anchorIndex, shownMonth, choosingMonth]);

  useEffect(() => {
    const anchor = input.current;
    const panel = calendar.current;
    function reposition() {
      if (panel.matches(':popover-open')) positionCalendar(anchor, panel);
    }
    const observer = new ResizeObserver(reposition);
    observer.observe(panel);
    window.addEventListener('resize', reposition);
    window.addEventListener('scroll', reposition, true);
    return () => {
      observer.disconnect();
      window.removeEventListener('resize', reposition);
      window.removeEventListener('scroll', reposition, true);
    };
  }, []);

  function toggleCalendar() {
    const panel = calendar.current;
    if (panel.matches(':popover-open')) {
      panel.hidePopover();
      return;
    }
    moveToMonth(selected ?? todayDate);
    setChoosingMonth(false);
    panel.showPopover();
    positionCalendar(input.current, panel);
  }

  function selectWeek(week) {
    calendar.current.hidePopover();
    trigger.current.focus({ preventScroll: true });
    onChange(week);
  }

  function moveToMonth(date) {
    setShownMonth(date);
    setFirstVisibleWeek(null);
  }

  function trackVisibleWeek(event) {
    const list = event.currentTarget;
    const height = list.lastElementChild.firstElementChild.offsetHeight;
    if (height) setFirstVisibleWeek(Math.floor(list.scrollTop / height));
  }

  function toggleMonthChooser() {
    moveToMonth(activeMonth);
    setChoosingMonth(!choosingMonth);
  }

  const step = choosingMonth ? 12 : 1;
  return <div className={styles.picker}>
    <label htmlFor={id}>Reporting week</label>
    <span className={styles.field}>
      <input ref={input} id={id} type="week" value={value} onChange={event => onChange(event.target.value)}
        onKeyDown={event => {
          if (event.altKey && event.key === 'ArrowDown') {
            event.preventDefault();
            toggleCalendar();
          }
        }}/>
      <button ref={trigger} type="button" className={styles.trigger} aria-label="Show week picker"
        aria-haspopup="dialog" aria-controls={id + '-calendar'} onClick={toggleCalendar}>
        <span className={styles.calendarIcon} aria-hidden="true"/>
      </button>
    </span>
    <div ref={calendar} id={id + '-calendar'} className={styles.calendar} popover="auto"
      role="dialog" aria-label="Choose reporting week">
      <div className={styles.monthNavigation}>
        <button type="button" aria-expanded={choosingMonth} onClick={toggleMonthChooser}>
          {monthFormat.format(activeMonth)} <span aria-hidden="true">▾</span>
        </button>
        <span className={styles.arrows}>
          <button type="button" aria-label={choosingMonth ? 'Previous year' : 'Previous month'}
            onClick={() => moveToMonth(new Date(Date.UTC(year, monthIndex - step, 1)))}>‹</button>
          <button type="button" aria-label={choosingMonth ? 'Next year' : 'Next month'}
            onClick={() => moveToMonth(new Date(Date.UTC(year, monthIndex + step, 1)))}>›</button>
        </span>
      </div>
      {choosingMonth ? <div className={styles.months}>
        {Array.from({ length: 12 }, (_, index) => {
          const date = new Date(Date.UTC(year, index, 1));
          return <button key={index} type="button" aria-label={monthFormat.format(date)}
            aria-pressed={index === monthIndex} onClick={() => {
              moveToMonth(date);
              setChoosingMonth(false);
            }}>{shortMonthFormat.format(date)}</button>;
        })}
      </div> : <div ref={weekList} className={styles.weekScroller} onScroll={trackVisibleWeek}
        role="group" aria-label="Calendar weeks">
        <div className={styles.weekdays} aria-hidden="true">
          <span className={styles.weekNumber}>Week</span>
          {weekdays.map(day => <span key={day}>{day}</span>)}
        </div>
        <div className={styles.weeks}>
          {weeks.map((monday, index) => {
            const week = isoWeek(monday);
            return <button key={week} type="button" className={styles.week} aria-pressed={week === value}
              tabIndex={index >= visibleIndex && index < visibleIndex + visibleWeeks ? 0 : -1}
              aria-label={week + ', ' + dayFormat.formatRange(monday, addDays(monday, 6))}
              onClick={() => selectWeek(week)}>
              <span className={styles.weekNumber} aria-hidden="true">{Number(week.slice(-2))}</span>
              {weekdays.map((weekday, index) => {
                const day = addDays(monday, index);
                return <time key={weekday} dateTime={day.toISOString().slice(0, 10)} aria-hidden="true"
                  className={day.getUTCMonth() === monthIndex ? undefined : styles.outsideMonth}>
                  {day.getUTCDate()}
                </time>;
              })}
            </button>;
          })}
        </div>
      </div>}
      <div className={styles.actions}>
        <button type="button" onClick={() => selectWeek('')}>Clear</button>
        <button type="button" onClick={() => selectWeek(currentReportingWeek())}>This week</button>
      </div>
    </div>
  </div>;
}
