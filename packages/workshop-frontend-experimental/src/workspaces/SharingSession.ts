import type {
  AccessRequestInfo,
  AffectedCollaborator,
  AiChatMetadata,
  CollaboratorInfo,
  GatekeeperClient,
  GatekeeperVendorInfo,
  LinkAccess,
  ObserverBindingNeed,
  Overseer,
  WorkpieceId,
  WorkspaceMetadata,
} from '@gadgets/workshop-shared/api'
import { findGadget, type ListingOverseer } from '@/aside/gadgetLink'
import { appliesTo, grantOf, holdsOnlyView, linkTargetOf, removalOutcome, type GadgetAccess, type RemovalOutcome, type ShareTarget } from './sharingRules'

type Calls =
  | 'getMetadata'
  | 'listCollaborators'
  | 'listObserverRequirements'
  | 'deleteChat'
  | 'addCollaborator'
  | 'changeCollaboratorAccess'
  | 'previewRemoveCollaborator'
  | 'removeCollaborator'
  | 'listLinkPolicies'
  | 'setLinkPolicy'
  | 'listAccessRequests'
  | 'approveAccessRequest'
  | 'denyAccessRequest'

/** The part of a gatekeeper stub that sharing uses when removing a protected resource. */
export type SharingGatekeeper = Pick<GatekeeperClient<unknown>, 'getId' | 'listChatsUsing' | 'remove'> & Disposable

/**
 * The part of a workspace's Overseer that sharing uses, its listing (for a shared gadget's link
 * id) among it, and the lease that must be disposed.
 */
export type SharingOverseer = Pick<Overseer, Calls> & ListingOverseer & Disposable & {
  getGatekeeperById(id: WorkpieceId): SharingGatekeeper
  /** Calls `callback` once the workspace can no longer be reached through this, such as when it restarted. */
  onRpcBroken(callback: (error: unknown) => void): void
}

/**
 * What is shared's link policy: what anyone signed in to the deployment who opens its address
 * gets, or nothing ("off"). It is what is shared's own, whoever set it.
 */
export type LinkState =
  | { status: 'loading' }
  | { status: 'failed' }
  | { status: 'off' }
  /** `access` is what opening it gives: a workspace's "join", a gadget's use or only a view of its snapshot. */
  | { status: 'on'; access: LinkAccess }

export type SharingSnapshot =
  | { status: 'loading' }
  | { status: 'failed'; message: string }
  | {
      status: 'ready'
      metadata: WorkspaceMetadata
      /**
       * Who it is shared with, the owner aside, in the server's order. Someone who can only use it
       * is not told, so for them there is nobody.
       */
      collaborators: CollaboratorInfo[]
      /** What someone it is shared with must have their own access to before they can open it, once read. */
      requirements?: ObserverBindingNeed[]
      /** Cached requirements stay visible while a reopened workspace checks them again. */
      requirementsSettled: boolean
      /** The services there are, to say which of those asks for a sign-in. Unknown until read. */
      vendors?: GatekeeperVendorInfo[]
      /** True when reading vendors failed (distinguishes settled-failed from still-loading). */
      vendorsFailed?: true
      /** Unknown to whoever cannot share it, and where it is not being shared. */
      link?: LinkState
      /**
       * A shared gadget's url id (`GadgetSummary.urlId`), which its link names it by, once read,
       * or why it could not be (`retryUrlId`).
       */
      urlId?: { status: 'ready'; urlId: string } | { status: 'failed'; message: string }
      /**
       * Who asked for access to what is shared (the workspace, or the gadget), first asked first,
       * once read. Someone who can only use it is not told, and nor is anyone where they could not be read.
       */
      requests?: AccessRequestInfo[]
    }

export type SharingSource = {
  /** Opens the workspace, on whichever connection is current. */
  open: () => SharingOverseer
  /**
   * For a dialog that shares it, rather than a page that lists who has it: what is shared (the
   * workspace, or one of its gadgets), whose link policy is read, and the services there are, for
   * what its connections ask of whoever it is shared with. Without it only the people are read.
   */
  sharing?: { target: ShareTarget; vendors: () => Promise<GatekeeperVendorInfo[]> }
}

const LOADING: SharingSnapshot = { status: 'loading' }
// After the workspace was lost, it is opened again after this.
const RETRY_DELAY = 1000

const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error))

/**
 * Who a workspace is shared with, and the changes to it, while something that shows them is
 * there. Observable through `subscribe`/`getSnapshot` (for `useSyncExternalStore`).
 *
 * Nothing happens until `start()`, and `stop()` releases the workspace, so the pair is safe to run
 * twice in a row. Every change reads the people again once it is through, since one change can
 * narrow what others have, and the server says only whose.
 */
export class SharingSession {
  #snapshot: SharingSnapshot = LOADING
  #listeners = new Set<() => void>()
  #overseer: SharingOverseer | undefined
  // Bumped by every start() and stop(), so a read from an earlier one can tell it is stale.
  #run = 0
  #retry: ReturnType<typeof setTimeout> | undefined
  // Abandons the run's lookup of a gadget's url id, whose listing may never finish once the
  // workspace is let go.
  #left: AbortController | undefined

  constructor(private readonly source: SharingSource) {}

  subscribe = (listener: () => void) => {
    this.#listeners.add(listener)
    return () => this.#listeners.delete(listener)
  }

  getSnapshot = () => this.#snapshot

  #publish(snapshot: SharingSnapshot) {
    this.#snapshot = snapshot
    for (const listener of this.#listeners) listener()
  }

  #update(change: Partial<Extract<SharingSnapshot, { status: 'ready' }>>) {
    if (this.#snapshot.status === 'ready') this.#publish({ ...this.#snapshot, ...change })
  }

  start() {
    this.stop()
    const run = this.#run
    if (this.source.sharing) this.#update({ requirementsSettled: false })
    const overseer = this.source.open()
    this.#overseer = overseer
    this.#left = new AbortController()
    overseer.onRpcBroken(() => {
      if (run !== this.#run) return
      // What is shown stays up while the workspace is opened again.
      this.#retry = setTimeout(() => this.start(), RETRY_DELAY)
    })
    void this.#load(run, overseer)
  }

  stop() {
    this.#run++
    clearTimeout(this.#retry)
    this.#left?.abort()
    this.#left = undefined
    this.#overseer?.[Symbol.dispose]()
    this.#overseer = undefined
  }

  async #load(run: number, overseer: SharingOverseer) {
    let metadata: WorkspaceMetadata
    let collaborators: CollaboratorInfo[]
    try {
      metadata = await overseer.getMetadata()
      // Someone who can only use it may not ask who else can.
      collaborators = metadata.role === 'use' ? [] : await overseer.listCollaborators()
    } catch (error) {
      if (run !== this.#run) return
      if (this.#snapshot.status === 'ready') this.#update({ requirementsSettled: true })
      else this.#publish({ status: 'failed', message: messageOf(error) })
      return
    }
    if (run !== this.#run) return
    const before = this.#snapshot.status === 'ready' ? this.#snapshot : undefined
    const { sharing } = this.source
    const shares = sharing !== undefined && metadata.role !== 'use'
    this.#publish({
      status: 'ready',
      metadata,
      collaborators,
      requirements: before?.requirements,
      requirementsSettled: false,
      vendors: before?.vendors,
      link: shares ? before?.link ?? { status: 'loading' } : undefined,
      urlId: before?.urlId,
      requests: before?.requests,
    })
    if (before?.urlId?.status !== 'ready') this.#loadUrlId(run, overseer)
    if (metadata.role !== 'use') void this.#loadRequests(run, overseer)
    if (!shares) return
    // None of these holds up the people, and none failing stops anyone being added.
    overseer.listObserverRequirements(grantOf(sharing.target)).then(
      (requirements) => { if (run === this.#run) this.#update({ requirements, requirementsSettled: true }) },
      () => { if (run === this.#run) this.#update({ requirementsSettled: true }) },
    )
    if (!before?.vendors) {
      sharing.vendors().then(
        (vendors) => { if (run === this.#run) this.#update({ vendors, vendorsFailed: undefined }) },
        () => { if (run === this.#run) this.#update({ vendorsFailed: true }) },
      )
    }
    void this.#loadLink(run, overseer, sharing)
  }

  // A shared gadget's url id, which Copy link needs, from the listing of the workspace already
  // open, rather than opening it again, which would verify the viewer's access all over. Whoever
  // only uses the gadget copies its link too.
  #loadUrlId(run: number, overseer: SharingOverseer) {
    const target = this.source.sharing?.target
    if (target?.kind !== 'gadget') return
    this.#update({ urlId: undefined })
    findGadget(overseer, ({ id }) => id === target.gadgetId, this.#left?.signal).then(
      (found) => {
        if (run === this.#run) this.#update({ urlId: found ? { status: 'ready', urlId: found.urlId } : { status: 'failed', message: 'It is no longer one of the workspace’s gadgets.' } })
      },
      (error: unknown) => {
        if (run === this.#run) this.#update({ urlId: { status: 'failed', message: messageOf(error) } })
      },
    )
  }

  /** Reads a shared gadget's url id again, after it could not be. */
  retryUrlId() {
    if (this.#overseer) this.#loadUrlId(this.#run, this.#overseer)
  }

  async #loadLink(run: number, overseer: SharingOverseer, { target }: NonNullable<SharingSource['sharing']>) {
    try {
      const policy = (await overseer.listLinkPolicies()).find((each) => appliesTo(each.target, target))
      if (run === this.#run) this.#update({ link: policy ? { status: 'on', access: policy.access } : { status: 'off' } })
    } catch {
      if (run === this.#run) this.#update({ link: { status: 'failed' } })
    }
  }

  // Who asked for access to what is shared. Failing, they are not shown, and nothing else stops.
  async #loadRequests(run: number, overseer: SharingOverseer) {
    try {
      const requests = await overseer.listAccessRequests()
      if (run === this.#run) this.#update({ requests: requests.filter((each) => appliesTo(each.target, this.#target())) })
    } catch {
      if (run === this.#run) this.#update({ requests: undefined })
    }
  }

  /**
   * Reads who it is shared with again, keeping what is shown up meanwhile, and resolves to them.
   * Who asked for access is read again too, as giving someone access ends their request.
   */
  async #reloadPeople() {
    const overseer = this.#require()
    const run = this.#run
    const asked = this.#snapshot.status === 'ready' && this.#snapshot.metadata.role !== 'use'
    const [collaborators] = await Promise.all([overseer.listCollaborators(), asked && this.#loadRequests(run, overseer)])
    if (run === this.#run) this.#update({ collaborators })
    return collaborators
  }

  #target(): ShareTarget {
    return this.source.sharing?.target ?? { kind: 'workspace' }
  }

  #require() {
    if (!this.#overseer) throw new Error('Sharing has not started.')
    return this.#overseer
  }

  // A gadget's people are taken off it alone, and a workspace's off all of it.
  #gadgetId() {
    const target = this.source.sharing?.target
    return target?.kind === 'gadget' ? target.gadgetId : undefined
  }

  /**
   * Shares it with `username`: the workspace, to edit, or the gadget, to use or, for `access`
   * "view", only to view. Resolves to who they are, or to nothing when there is no such account.
   * Sharing never narrows what someone has, so whoever could use a gadget still can once given a
   * view of it. The people are read again before it resolves, so they are listed by then.
   */
  async invite(username: string, access: GadgetAccess = 'use'): Promise<CollaboratorInfo | null> {
    const target = this.#target()
    const person = await this.#require().addCollaborator(username, grantOf(target, access))
    if (person) await this.#reloadPeople()
    return person
  }

  /**
   * Sets what someone has of the gadget shared: its use, given by the viewer beside whatever
   * else gives it, or only a view, which narrows the viewer's own edges of its use (the owner's:
   * all of them) in place. The people are read again whatever came of it, so that what is listed
   * is what there is, and it resolves to what they have of it then: still its use, where narrowing
   * left them it through someone else's share.
   */
  async changeAccess(profileId: string, access: GadgetAccess): Promise<GadgetAccess> {
    const gadgetId = this.#gadgetId()
    if (gadgetId === undefined) throw new Error('Only a gadget is shared to use or to view.')
    let people: CollaboratorInfo[] | undefined
    try {
      await this.#require().changeCollaboratorAccess(profileId, gadgetId, access)
    } finally {
      people = await this.#reloadPeople().catch(() => undefined)
    }
    const person = people?.find(({ profile }) => profile.id === profileId)
    return person ? (holdsOnlyView(person.access, gadgetId) ? 'view' : 'use') : access
  }

  /** What taking someone's access away would do: what is left to them, and who else would lose it. */
  async previewRemoval(profileId: string): Promise<RemovalOutcome> {
    return removalOutcome(profileId, await this.#require().previewRemoveCollaborator(profileId, this.#gadgetId()))
  }

  /**
   * Takes someone's access away, to the gadget shared or else to all of it: the owner's taking
   * cuts every way they have it, the link's included, anyone else's only what they gave. Those who
   * have it only through them lose it too, apart from `keep`, who keep what they would have lost
   * as the viewer's. Resolves to whose access narrowed: nobody's, when they still have it some
   * other way.
   */
  async remove(profileId: string, keep: string[]): Promise<AffectedCollaborator[]> {
    const removed = await this.#require().removeCollaborator(profileId, keep, this.#gadgetId())
    await this.#reloadPeople()
    return removed
  }

  /**
   * Lets in whoever asked for access to what is shared: invites them as the viewer, to edit the
   * workspace, or to use the gadget or, for `access` "view", only to view it. Resolves to who they
   * are now; the people, and who asked, are read again before it does.
   */
  async approve(profileId: string, access: GadgetAccess = 'use'): Promise<CollaboratorInfo> {
    const person = await this.#require().approveAccessRequest(profileId, grantOf(this.#target(), access))
    await this.#reloadPeople()
    return person
  }

  /** Turns down someone's request for access to what is shared, which they are not told: they may ask again. */
  async deny(profileId: string): Promise<void> {
    const overseer = this.#require()
    const run = this.#run
    try {
      await overseer.denyAccessRequest(profileId, linkTargetOf(this.#target()))
    } finally {
      await this.#loadRequests(run, overseer)
    }
  }

  /**
   * Lists the chats that read data through any of `gatekeeperIds`, deduplicated by chat id.
   * Called before removing a protected resource so those chats are shown before they are deleted.
   */
  async chatsUsingResource(gatekeeperIds: readonly WorkpieceId[]): Promise<Pick<AiChatMetadata, 'id' | 'title'>[]> {
    const overseer = this.#require()
    const chats = new Map<number, Pick<AiChatMetadata, 'id' | 'title'>>()
    for (const id of gatekeeperIds) {
      // Disposed by hand: `using` is not lowered for every browser this runs in.
      const gatekeeper = overseer.getGatekeeperById(id)
      try {
        for (const chat of await gatekeeper.listChatsUsing()) {
          if (!chats.has(chat.id)) chats.set(chat.id, { id: chat.id, title: chat.title })
        }
      } finally {
        gatekeeper[Symbol.dispose]()
      }
    }
    return [...chats.values()]
  }

  /**
   * Removes the connections in `gatekeeperIds` from the workspace, deleting `chatIds` first so no
   * chat that read through them remains. Verifies each connection exists before deleting any chat;
   * if any chat fails to delete, the connections are kept and the error is thrown. Refreshes the
   * workspace's observer requirements and metadata afterward.
   */
  async removeResource(gatekeeperIds: readonly WorkpieceId[], chatIds: readonly number[]): Promise<void> {
    const overseer = this.#require()
    const run = this.#run
    const stubs = gatekeeperIds.map((id) => overseer.getGatekeeperById(id))
    let touched = false
    try {
      // Resolved first: a lookup that fails must leave every chat in place.
      await Promise.all(stubs.map((stub) => stub.getId()))
      const failed = (await Promise.allSettled(chatIds.map((id) => overseer.deleteChat(id))))
        .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
      if (failed.length > 0) {
        throw new Error(failed.length === 1
          ? 'Resource kept because one chat could not be deleted.'
          : `Resource kept because ${failed.length} chats could not be deleted.`,
        { cause: failed.map(({ reason }) => reason) })
      }
      for (const stub of stubs) {
        await stub.remove()
        touched = true
      }
    } finally {
      for (const stub of stubs) stub[Symbol.dispose]()
      if (touched && run === this.#run) {
        const target = this.#target()
        await Promise.all([
          overseer.listObserverRequirements(grantOf(target)).then(
            (requirements) => { if (run === this.#run) this.#update({ requirements, requirementsSettled: true }) },
            () => {},
          ),
          overseer.getMetadata().then(
            (metadata) => { if (run === this.#run) this.#update({ metadata }) },
            () => {},
          ),
        ])
      }
    }
  }

  /**
   * Sets what what is shared's link gives: nothing ("off"), or what is shared, a workspace to
   * join, a gadget for its use or only a view. Whoever came in by it keeps what it gave them,
   * turned off or narrowed, as the viewer's invitation (`"everyone"`, decided by the server in the
   * same step as the change): they are listed with the rest and taken off one at a time, never all
   * at once by a switch. A failure leaves the link as it was.
   */
  async setLink(access: LinkAccess | 'off') {
    const snapshot = this.#snapshot
    const sharing = this.source.sharing
    if (snapshot.status !== 'ready' || !snapshot.link || !sharing) return
    const { link } = snapshot
    if (link.status === 'loading' || link.status === 'failed') return
    if (access === (link.status === 'on' ? link.access : 'off')) return
    const run = this.#run
    await this.#require().setLinkPolicy(linkTargetOf(sharing.target), access === 'off' ? null : access, 'everyone')
    if (run === this.#run) this.#update({ link: access === 'off' ? { status: 'off' } : { status: 'on', access } })
    await this.#reloadPeople()
  }
}
